mod control;
mod executor;
mod health;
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
        "worker start" => runtime::worker().await,
        _ if args.len() >= 2 => control::command(&args).await,
        _ => Err(std::io::Error::other("invalid command")),
    }
}
