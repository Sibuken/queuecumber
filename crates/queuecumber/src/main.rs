mod backend;
mod catalog;
mod cli;
mod control;
mod executor;
mod health;
mod notifications;
mod panel;
mod relay;
mod replay;
mod runtime;
mod telemetry;
mod watcher;
mod wire;

fn main() -> std::io::Result<()> {
    let args: Vec<_> = std::env::args().skip(1).collect();
    #[cfg(all(feature = "source-amqp", feature = "postgresql"))]
    if let [sub, cmd, rest @ ..] = args.as_slice()
        && sub == "subscriptions"
        && matches!(cmd.as_str(), "policy-request" | "policy-status")
    {
        let reply = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()?
            .block_on(subscriptions::supervisor::operator(cmd, rest));
        println!("{reply}");
        std::process::exit(if reply["ok"] == true { 0 } else { 1 });
    }
    #[cfg(all(feature = "source-amqp", feature = "postgresql"))]
    if let [sub, cmd, path] = args.as_slice()
        && sub == "subscriptions"
        && cmd == "rotate-key"
    {
        return tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()?
            .block_on(subscriptions::credentials::rotate(path));
    }
    if args.first().is_some_and(|s| s == "subscriptions") {
        std::process::exit(subscriptions::cli::command(&args[1..]));
    }
    run(args)
}
#[tokio::main(flavor = "current_thread")]
async fn run(args: Vec<String>) -> std::io::Result<()> {
    match args.join(" ").as_str() {
        "--version" => {
            println!("queuecumber {}", env!("CARGO_PKG_VERSION"));
            Ok(())
        }
        "probe" => executor::probe().await,
        "codec" => wire::codec(),
        "catalog export" => {
            let manifest = catalog::manifest()
                .await
                .map_err(|_| std::io::Error::other("invalid application catalog"))?;
            println!("{manifest}");
            Ok(())
        }
        "db migrate" => backend::migrate(false).await,
        "db migrate --schema-only" => backend::migrate(true).await,
        "ui" => control::serve().await,
        "worker plan" | "worker plan --json" => {
            runtime::plan(backend::configured()?.worker()?, args.len() == 3).await
        }
        "worker start" | "worker start --subscriptions-only" => {
            if std::env::var("QUEUECUMBER_EMBED_UI").as_deref() == Ok("1") {
                tokio::spawn(async {
                    if control::serve().await.is_err() {
                        eprintln!("management unavailable");
                    }
                });
            }
            runtime::worker(backend::configured()?.worker()?, args.len() == 3).await
        }
        _ if matches!(args.as_slice(), [db, sql, ..] if db == "db" && sql == "sql") => {
            backend::configured()?.script(&args[2..])
        }
        _ if args.first().is_some_and(|arg| arg == "outbox") => {
            let result = if args.len() == 2 && args[1] == "migrate" {
                backend::source()?.install_outbox().await
            } else {
                relay::command(&args[1..]).await
            };
            result.inspect_err(|_| {
                eprintln!(
                    "Outbox command failed. Check database roles, separate DSNs and migrations."
                );
            })
        }
        _ if args.first().is_some_and(|v| v == "watch") => watcher::command(&args[1..]).await,
        _ if args.len() >= 2 => cli::command(&args).await,
        _ => Err(std::io::Error::other("invalid command")),
    }
}

mod subscriptions;
