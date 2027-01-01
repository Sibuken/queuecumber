use axum::{
    Router,
    extract::State,
    http::{StatusCode, header},
    response::IntoResponse,
    routing::get,
};
use queuecumber_core::journal::Journal;
use std::{
    io::Result,
    sync::Arc,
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
    pub paused: usize,
}
type Receiver = watch::Receiver<Health>;
fn status(ok: bool) -> StatusCode {
    if ok {
        StatusCode::OK
    } else {
        StatusCode::SERVICE_UNAVAILABLE
    }
}
pub async fn start(db: Arc<dyn Journal>) -> Result<(watch::Sender<Health>, watch::Sender<String>)> {
    let snapshot = SNAPSHOT
        .get_or_init(|| watch::channel(String::new()).0)
        .clone();
    let (tx, rx) = watch::channel(Health {
        started: false,
        ready: false,
        updated: Instant::now(),
        restarts: 0,
        available: 0,
        busy: 0,
        paused: 0,
    });
    let app = Router::new()
        .route("/startupz", get(startup))
        .route("/livez", get(live))
        .route("/readyz", get(ready))
        .route("/metrics", get(move |state| metrics(state, db)))
        .with_state(rx);
    let addr = std::env::var("QUEUECUMBER_HTTP").unwrap_or_else(|_| "127.0.0.1:8080".into());
    let socket = tokio::net::TcpListener::bind(addr).await?;
    tokio::spawn(async move {
        if let Err(e) = axum::serve(socket, app).await {
            eprintln!("probe server: {e}")
        }
    });
    Ok((tx, snapshot))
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
async fn metrics(State(rx): State<Receiver>, db: Arc<dyn Journal>) -> impl IntoResponse {
    let h = *rx.borrow();
    let mut out = format!(
        "queuecumber_restarts_total {}\nqueuecumber_available_slots {}\nqueuecumber_busy_slots {}\nqueuecumber_paused_slots {}\nqueuecumber_loop_blocks {}\n{}",
        h.restarts,
        h.available,
        h.busy,
        h.paused,
        BLOCKS.load(Ordering::Relaxed),
        SNAPSHOT.get().unwrap().borrow().clone()
    );
    db.local_metrics(&mut out);
    crate::subscriptions::supervisor::metrics(&mut out);
    (
        [(
            header::CONTENT_TYPE,
            "text/plain; version=0.0.4; charset=utf-8",
        )],
        out,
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
