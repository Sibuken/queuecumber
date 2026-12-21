//! Only a direct session holding the journal lock may run global maintenance.
//! A separate, leader-only connection keeps slow metrics off the timer path.
use crate::{pool::Pool, tls::Tls};
use serde_json::Value;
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
    tokio::select! {
        result = schedule => result,
        _ = collect(dsn, session, snapshot) => Err(Error::other("metrics stopped")),
    }
}

async fn collect(dsn: &str, session: &str, snapshot: &watch::Sender<String>) {
    let pool = Pool::new(dsn.into(), 1).named("qc-metrics");
    let mut timer = interval(2 * SECOND);
    timer.set_missed_tick_behavior(MissedTickBehavior::Skip);
    let mut cycles = 0;
    loop {
        timer.tick().await;
        let sample = async {
            let db = pool.get().await?;
            db.batch_execute("SET statement_timeout=1500")
                .await
                .map_err(Error::other)?;
            let row = db
                .query_one("select queuecumber.monitoring()", &[])
                .await
                .map_err(Error::other)?;
            let data: Value = row.get(0);
            // Do the expensive read before taking the session row lock.
            db.execute(
                "update queuecumber.worker_sessions set sampled_at=clock_timestamp(), metrics=$2 where id=$1::text::uuid",
                &[&session, &data],
            ).await.map_err(Error::other)?;
            publish(snapshot, Some(data), true);
            if cycles == 0 {
                let row = db
                    .query_one("select queuecumber.cleanup(now(),$1)", &[&CLEANUP_BATCH])
                    .await
                    .map_err(Error::other)?;
                let purged: i32 = row.get(0);
                // Keep draining every tick while a backlog fills the batch.
                cycles = if purged >= CLEANUP_BATCH {
                    0
                } else {
                    (cycles + 1) % 30
                };
            } else {
                cycles = (cycles + 1) % 30;
            }
            db.recycle();
            Ok::<_, Error>(())
        };
        if !matches!(timeout(4 * SECOND, sample).await, Ok(Ok(()))) {
            publish(snapshot, None, true);
        }
    }
}
