mod control;
mod executor;
mod health;
mod panel;
mod postgres;
mod runtime;
mod wire;

#[tokio::main(flavor = "current_thread")]
async fn main() -> std::io::Result<()> {
    let args: Vec<_> = std::env::args().skip(1).collect();
    match args.join(" ").as_str() {
        "--version" => {
            println!("queuecumber {}", env!("CARGO_PKG_VERSION"));
            Ok(())
        }
        "probe" => executor::probe().await,
        "codec" => wire::codec(),
        "db migrate" => runtime::migrate().await,
        "ui" => control::serve().await,
        "worker start" => {
            if std::env::var("QUEUECUMBER_EMBED_UI").as_deref() == Ok("1") {
                tokio::spawn(async {
                    if control::serve().await.is_err() {
                        eprintln!("management unavailable");
                    }
                });
            }
            runtime::worker().await
        }
        _ if matches!(args.as_slice(), [db, sql, ..] if db == "db" && sql == "sql") => {
            python_module("queuecumber.backends.postgresql.sql", &args[2..])
        }
        _ if args.first().is_some_and(|arg| arg == "outbox") => {
            python_module("queuecumber.outbox", &args[1..])
        }
        _ if args.len() >= 2 => control::command(&args).await,
        _ => Err(std::io::Error::other("invalid command")),
    }
}

fn python_module(module: &str, args: &[String]) -> std::io::Result<()> {
    use std::os::unix::process::CommandExt;
    Err(std::process::Command::new("python")
        .args(["-m", module])
        .args(args)
        .exec())
}
