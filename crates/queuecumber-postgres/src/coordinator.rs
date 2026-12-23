//! Only a direct session holding the journal lock may run global maintenance.
//! Leader-only connections isolate retention and metrics from the timer path.
use crate::{pool::Pool, tls::Tls};
use serde_json::{Value, json};
use std::{
    future::poll_fn,
    io::{Error, Result},
    time::Duration,
};
use tokio::{
    sync::watch,
    time::{MissedTickBehavior, interval, sleep, timeout},
};
use tokio_postgres::{AsyncMessage, Client, Config};

const SECOND: Duration = Duration::from_secs(1);
const CLEANUP_BATCH: i32 = 200;

pub(crate) async fn run(dsn: &str, session: &str, snapshot: watch::Sender<String>) {
    let Ok(mut config) = dsn.parse::<Config>() else {
        return;
    };
    config
        .application_name("qc-coordinator")
        .connect_timeout(3 * SECOND);
    loop {
        if let Ok((db, mut conn)) = config.connect(Tls).await {
            let (wake, notifications) = watch::channel(());
            // Dropping the driver closes the exact socket owning the lock,
            // including on cancellation, timeout or a PostgreSQL restart.
            let driver = async {
                while let Some(Ok(message)) = poll_fn(|cx| conn.poll_message(cx)).await {
                    if let AsyncMessage::Notification(_) = message {
                        wake.send_replace(());
                    }
                }
            };
            tokio::select! {
                _ = driver => {},
                _ = coordinate(&db, dsn, session, &snapshot, notifications) => {},
            }
        }
        snapshot.send_replace(String::new());
        sleep(SECOND).await;
    }
}

fn publish(snapshot: &watch::Sender<String>, data: Option<Value>, leader: bool) {
    let mut metrics = format!("queuecumber_coordinator {}\n", u8::from(leader));
    if let Some(Value::Object(fields)) = data {
        for (key, value) in fields {
            if value.is_number() && key.bytes().all(|c| c.is_ascii_lowercase() || c == b'_') {
                metrics.push_str(&format!("queuecumber_{key} {value}\n"));
            }
        }
    }
    snapshot.send_replace(metrics);
}

async fn coordinate(
    db: &Client,
    dsn: &str,
    session: &str,
    snapshot: &watch::Sender<String>,
    mut notifications: watch::Receiver<()>,
) -> Result<()> {
    timeout(
        3 * SECOND,
        db.batch_execute("SET statement_timeout=2000; SET idle_session_timeout=5000"),
    )
    .await?
    .map_err(Error::other)?;
    loop {
        let row = timeout(
            3 * SECOND,
            db.query_one(
                "select pg_try_advisory_lock(17439002),
             (select metrics from queuecumber.worker_sessions
              where sampled_at is not null and sampled_at > now()-interval '10 seconds'
              order by sampled_at desc limit 1)",
                &[],
            ),
        )
        .await?
        .map_err(Error::other)?;
        let leader = row.get(0);
        publish(snapshot, row.get(1), leader);
        if leader {
            break;
        }
        sleep(SECOND).await;
    }
    // Subscribe before checking deadlines. Never acquire the session lock twice.
    timeout(3 * SECOND, db.batch_execute("LISTEN qc_maintenance"))
        .await?
        .map_err(Error::other)?;
    let schedule = async {
        loop {
            let row = timeout(
                3 * SECOND,
                db.query_one("select queuecumber.apply('tick','{}')::int", &[]),
            )
            .await?
            .map_err(Error::other)?;
            let delay = row.get::<_, i32>(0).clamp(1, 250);
            tokio::select! {
                _ = sleep(Duration::from_millis(delay as u64)) => {},
                result = notifications.changed() => result.map_err(Error::other)?,
            }
        }
    };
    let (cleanup_tx, cleanup_rx) = watch::channel(json!({}));
    tokio::select! {
        result = schedule => result,
        _ = cleanup(dsn, cleanup_tx) => Err(Error::other("cleanup stopped")),
        _ = collect(dsn, session, snapshot, cleanup_rx) => Err(Error::other("metrics stopped")),
    }
}

async fn clean_category(pool: &Pool, category: &str) -> Result<(i32, Option<f64>)> {
    let db = pool.get().await?;
    db.batch_execute("SET statement_timeout=1500")
        .await
        .map_err(Error::other)?;
    // Each statement commits before the next category can block or time out.
    let result = db
        .query_one(
            "select processed,lag_seconds from queuecumber.cleanup_category(now(),$1,$2)",
            &[&CLEANUP_BATCH, &category],
        )
        .await;
    db.recycle();
    let row = result.map_err(Error::other)?;
    Ok((row.get(0), row.get(1)))
}

async fn cleanup(dsn: &str, metrics: watch::Sender<Value>) {
    let pool = Pool::new(dsn.into(), 1).named("qc-cleanup");
    let mut timer = interval(2 * SECOND);
    timer.set_missed_tick_behavior(MissedTickBehavior::Skip);
    let mut categories = ["history", "logs", "keys", "receipts", "audit"].map(|name| (name, 0));
    let mut gauges = json!({"cleanup_failed": 0});
    loop {
        timer.tick().await;
        let mut ran = false;
        let mut failed = false;
        let mut full = false;
        for (category, skip) in &mut categories {
            if *skip > 0 {
                *skip -= 1;
                continue;
            }
            ran = true;
            match timeout(3 * SECOND, clean_category(&pool, category)).await {
                Ok(Ok((count, lag))) => {
                    if *category != "history" {
                        gauges[format!("cleanup_{category}_lag_seconds")] = json!(lag);
                    }
                    if count == CLEANUP_BATCH {
                        full = true;
                    } else {
                        // Only saturated or failed categories run again on the next tick.
                        *skip = 29;
                    }
                }
                _ => {
                    failed = true;
                    metrics.send_replace(json!({"cleanup_failed": 1}));
                }
            }
        }
        // Use the existing maintenance connection, with an independent budget.
        // Leave the ordinary TTL categories on their own retry schedules.
        let error = !matches!(timeout(SECOND, evict(&pool)).await, Ok(Ok(())));
        let changed = gauges["log_eviction_failed"] != u8::from(error);
        gauges["log_eviction_failed"] = json!(u8::from(error));
        if ran && !failed {
            gauges["cleanup_batch_full"] = json!(u8::from(full));
            metrics.send_replace(gauges.clone());
        } else if changed {
            metrics.send_modify(|current| current["log_eviction_failed"] = json!(u8::from(error)));
        }
    }
}

// Each statement commits separately and releases the previous batch's locks.
async fn evict(pool: &Pool) -> Result<()> {
    let start = tokio::time::Instant::now();
    let db = pool.get().await?;
    db.batch_execute("SET statement_timeout=500")
        .await
        .map_err(Error::other)?;
    for _ in 0..16 {
        let row = db
            .query_one("select queuecumber.evict_logs(now(),$1)", &[&CLEANUP_BATCH])
            .await
            .map_err(Error::other)?;
        if !row.get::<_, bool>(0) || start.elapsed() >= Duration::from_millis(250) {
            break;
        }
    }
    db.recycle();
    Ok(())
}

async fn collect(
    dsn: &str,
    session: &str,
    snapshot: &watch::Sender<String>,
    cleanup: watch::Receiver<Value>,
) {
    let pool = Pool::new(dsn.into(), 1).named("qc-metrics");
    let mut previous = None;
    let mut timer = interval(2 * SECOND);
    timer.set_missed_tick_behavior(MissedTickBehavior::Skip);
    loop {
        timer.tick().await;
        let sample = async {
            let db = pool.get().await?;
            db.batch_execute("SET statement_timeout=1500")
                .await
                .map_err(Error::other)?;
            let cleanup_metrics = cleanup.borrow().clone();
            let row = db
                .query_one(
                    "select queuecumber.monitoring() || $1::jsonb || jsonb_build_object(
                    'log_storage_bytes',bytes,'log_storage_max_bytes',max_bytes,
                    'log_evictions_total',evicted,'log_eviction_active',active::int)
                    from queuecumber.log_storage",
                    &[&cleanup_metrics],
                )
                .await
                .map_err(Error::other)?;
            let mut data: Value = row.get(0);
            let now = tokio::time::Instant::now();
            let total = data["log_evictions_total"].as_u64().unwrap_or_default();
            if let Some((last, count)) = previous.replace((now, total)) {
                let elapsed = now.duration_since(last).as_secs_f64();
                if elapsed > 0.0 {
                    data["log_evictions_per_second"] =
                        json!(total.saturating_sub(count) as f64 / elapsed);
                }
            }
            // Do the expensive read before taking the session row lock.
            db.execute(
                "update queuecumber.worker_sessions set sampled_at=clock_timestamp(), metrics=$2 where id=$1::text::uuid",
                &[&session, &data],
            ).await.map_err(Error::other)?;
            publish(snapshot, Some(data), true);
            db.recycle();
            Ok::<_, Error>(())
        };
        if !matches!(timeout(4 * SECOND, sample).await, Ok(Ok(()))) {
            publish(snapshot, Some(cleanup.borrow().clone()), true);
        }
    }
}
