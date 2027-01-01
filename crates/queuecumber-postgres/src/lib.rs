mod backend;
mod coordinator;
pub use backend::PostgreSql;
mod log_policy;
mod logs;
mod metrics;
mod owner_batch;
mod pool;
mod subscriptions;
pub use subscriptions::policy_command;
mod tls;
mod worker;
pub use worker::{Postgres, Topic, subscribe};
pub mod control;
pub mod migrate;
pub mod outbox;
pub mod watch;

/// Operator SQL ships in the native binary.
pub fn script(args: &[String]) -> std::io::Result<()> {
    let [name] = args else {
        return Err(std::io::Error::other("expected an operator script name"));
    };
    let text = match name.as_str() {
        "roles" => {
            include_str!("../sql/admin/roles.sql")
        }
        "queue-waits" => include_str!("../sql/diagnostics/queue_waits.sql"),
        "queue-locks" => include_str!("../sql/diagnostics/queue_locks.sql"),
        _ => return Err(std::io::Error::other("unknown operator script")),
    };
    print!("{text}");
    Ok(())
}
