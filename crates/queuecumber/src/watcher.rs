//! Host-side Compose observer. The operator supplies a trusted project file.
use crate::backend::{self, setting};
use serde_json::json;
use std::{
    io::{Error, Result},
    path::Path,
    process::Stdio,
    time::{Duration, Instant},
};
use time::{OffsetDateTime, format_description::well_known::Rfc3339};
use tokio::{
    process::Command,
    time::{sleep, timeout},
};

fn valid(project: &str) -> bool {
    project.bytes().enumerate().all(|(i, b)| {
        b.is_ascii_lowercase() || b.is_ascii_digit() || (i != 0 && matches!(b, b'_' | b'-'))
    }) && !project.is_empty()
}

const PS: &[&str] = &["ps", "--status", "running", "-q", "worker"];
const UP: &[&str] = &["up", "--no-recreate", "--no-deps", "-d", "worker"];

fn compose(project: &str, path: &Path, args: &[&str]) -> Command {
    let mut cmd = Command::new("docker");
    cmd.kill_on_drop(true)
        .env_remove("WATCH_DSN")
        .args(["compose", "-p", project, "-f"])
        .arg(path)
        .args(args);
    cmd
}

async fn wake(project: &str, path: &Path) -> Result<Option<Duration>> {
    let start = Instant::now();
    let ps = timeout(Duration::from_secs(10), compose(project, path, PS).output()).await??;
    if !ps.status.success() {
        return Err(Error::other("compose ps failed"));
    }
    if ps.stdout.trim_ascii().is_empty() {
        let up = timeout(
            Duration::from_secs(60),
            compose(project, path, UP).stdout(Stdio::null()).status(),
        )
        .await??;
        if !up.success() {
            return Err(Error::other("compose up failed"));
        }
        return Ok(Some(start.elapsed()));
    }
    Ok(None)
}
pub async fn command(args: &[String]) -> Result<()> {
    let invalid = || {
        Error::other(
            "usage: queuecumber watch PROJECT [--file FILE] [--once] | queuecumber watch PROJECT --check-minimum N",
        )
    };
    let (project, options) = args
        .split_first()
        .filter(|(p, _)| valid(p))
        .ok_or_else(invalid)?;
    let (once, options) = match options {
        [rest @ .., flag] if flag == "--once" => (true, rest),
        _ => (false, options),
    };
    let build = setting("QC_BUILD")?;
    let observer = backend::configured()?.observer()?;
    let budget = Duration::from_secs(5);
    let path = match options {
        [flag, n] if !once && flag == "--check-minimum" => {
            let minimum = n.parse::<u32>().map_err(|_| invalid())?;
            if minimum == 0 && !timeout(budget, observer.registered(project, &build)).await?? {
                return Err(Error::other("scale-to-zero requires a live watcher"));
            }
            return Ok(());
        }
        [flag, path] if matches!(flag.as_str(), "--file" | "-f") => path.clone(),
        [] => setting("COMPOSE_FILE")?,
        _ => return Err(invalid()),
    };
    let path = Path::new(&path).canonicalize()?;
    if !path.is_file() {
        return Err(invalid());
    }
    loop {
        let result = async {
            let detected = timeout(budget, observer.poll(project, &build, !once))
                .await
                .map_err(|_| Error::other("watcher poll timed out"))?
                .map_err(|_| Error::other("watcher poll failed"))?;
            let Some(detected) = detected else {
                return Ok::<_, Error>(false);
            };
            let elapsed = wake(project, &path).await?;
            if once {
                let timestamp = OffsetDateTime::from(detected)
                    .format(&Rfc3339)
                    .map_err(Error::other)?;
                println!(
                    "{}",
                    json!({"detected_at":timestamp, "started":elapsed.is_some()})
                );
            } else if let Some(duration) = elapsed {
                println!("wake_seconds {}", duration.as_secs_f64());
            }
            Ok(true)
        }
        .await;
        let pause = match result {
            Ok(true) if once => return Ok(()),
            Ok(_) => 1,
            Err(e) if once => return Err(e),
            Err(e) => {
                eprintln!("{e}");
                3
            }
        };
        sleep(Duration::from_secs(pause)).await;
    }
}
#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn ac702_compose_uses_the_operator_manifest_and_only_the_worker() {
        let path = Path::new("/app/my worker.yaml");
        for (command, expected) in [
            (PS, vec!["ps", "--status", "running", "-q", "worker"]),
            (UP, vec!["up", "--no-recreate", "--no-deps", "-d", "worker"]),
        ] {
            let cmd = compose("orders-a", path, command);
            let cmd = cmd.as_std();
            assert_eq!(cmd.get_program(), "docker");
            assert!(
                cmd.get_args()
                    .eq(["compose", "-p", "orders-a", "-f", "/app/my worker.yaml"]
                        .into_iter()
                        .chain(expected))
            );
            assert!(
                cmd.get_envs()
                    .any(|(key, value)| key == "WATCH_DSN" && value.is_none())
            );
        }
    }

    #[test]
    fn only_compose_project_names() {
        assert!(super::valid("labels-a_0"));
        for p in ["", "--file", "../a", "a/b", "a b", "Ab", "_worker"] {
            assert!(!super::valid(p))
        }
    }
}
