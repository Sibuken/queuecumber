use axum::{Router, extract::State, http::StatusCode, routing::get};
use std::{
    io::Result,
    time::{Duration, Instant},
};
use tokio::sync::watch;

#[derive(Clone, Copy)]
pub struct Health {
    pub started: bool,
    pub ready: bool,
    pub updated: Instant,
    pub restarts: u64,
    pub available: usize,
    pub busy: usize,
}
type Receiver = watch::Receiver<Health>;
fn status(ok: bool) -> StatusCode {
    if ok {
        StatusCode::OK
    } else {
        StatusCode::SERVICE_UNAVAILABLE
    }
}
pub async fn start() -> Result<watch::Sender<Health>> {
    SNAPSHOT.get_or_init(|| watch::channel(String::new()).0);
    tokio::spawn(monitor());
    let (tx, rx) = watch::channel(Health {
        started: false,
        ready: false,
        updated: Instant::now(),
        restarts: 0,
        available: 0,
        busy: 0,
    });
    let app = Router::new()
        .route("/startupz", get(startup))
        .route("/livez", get(live))
        .route("/readyz", get(ready))
        .route("/metrics", get(metrics))
        .with_state(rx);
    let addr = std::env::var("QUEUECUMBER_HTTP").unwrap_or_else(|_| "127.0.0.1:8080".into());
    let socket = tokio::net::TcpListener::bind(addr).await?;
    tokio::spawn(async move {
        if let Err(e) = axum::serve(socket, app).await {
            eprintln!("probe server: {e}")
        }
    });
    Ok(tx)
}

async fn startup(State(rx): State<Receiver>) -> StatusCode {
    status(rx.borrow().started)
}
async fn live(State(rx): State<Receiver>) -> StatusCode {
    status(rx.borrow().updated.elapsed() < Duration::from_secs(12))
}
async fn ready(State(rx): State<Receiver>) -> StatusCode {
    let h = *rx.borrow();
    status(h.ready && h.updated.elapsed() < Duration::from_secs(4))
}
async fn metrics(State(rx): State<Receiver>) -> String {
    let h = *rx.borrow();
    format!(
        "queuecumber_restarts_total {}\nqueuecumber_available_slots {}\nqueuecumber_busy_slots {}\nqueuecumber_loop_blocks {}\n{}",
        h.restarts,
        h.available,
        h.busy,
        BLOCKS.load(Ordering::Relaxed),
        SNAPSHOT.get().unwrap().borrow().clone()
    )
}

use std::sync::{
    OnceLock,
    atomic::{AtomicU64, Ordering},
};
static BLOCKS: AtomicU64 = AtomicU64::new(0);
static SNAPSHOT: OnceLock<watch::Sender<String>> = OnceLock::new();
pub fn loop_blocked() {
    BLOCKS.fetch_add(1, Ordering::Relaxed);
}

async fn monitor() {
    let Ok(dsn) = std::env::var("QUEUECUMBER_LISTEN_DSN") else {
        return;
    };
    let Ok(mut config) = dsn.parse::<tokio_postgres::Config>() else {
        return;
    };
    config.application_name("qc-metrics");
    let mut timer = tokio::time::interval(Duration::from_secs(2));
    timer.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
    loop {
        timer.tick().await;
        let Ok((db, conn)) = config.connect(tokio_postgres::NoTls).await else {
            continue;
        };
        tokio::spawn(conn);
        if db
            .batch_execute("set statement_timeout=1500")
            .await
            .is_err()
        {
            continue;
        }
        let mut cycles = 0;
        loop {
            let Ok(row) = db.query_one("select queuecumber.monitoring()", &[]).await else {
                break;
            };
            let data: serde_json::Value = row.get(0);
            if let Some(fields) = data.as_object() {
                let snapshot = fields
                    .iter()
                    .map(|(key, value)| format!("queuecumber_{key} {value}\n"))
                    .collect::<String>();
                SNAPSHOT.get().unwrap().send_replace(snapshot);
            }
            if cycles == 0 {
                let _ = db
                    .execute("select queuecumber.cleanup(now(),32)", &[])
                    .await;
            }
            cycles = (cycles + 1) % 30;
            timer.tick().await;
        }
    }
}
