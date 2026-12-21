use crate::backend;
use futures_util::{StreamExt, stream};
use queuecumber_core::{IntentSource, StartTarget};

use serde_json::json;
use std::{
    io::{Error, Result},
    sync::atomic::{AtomicBool, AtomicUsize, Ordering},
    time::Duration,
};
use tokio::{
    signal::unix::{SignalKind, signal},
    time::{sleep, timeout},
};

const LIMIT: usize = 32;
const MAX_IN_FLIGHT: usize = 32;

async fn batch(
    source: &dyn IntentSource,
    target: &dyn StartTarget,
    parallelism: usize,
    stop: &AtomicBool,
) -> Result<usize> {
    let claimed = AtomicUsize::new(0);
    let mut tasks = stream::iter(0..parallelism)
        .map(|_| async {
            let mut delivered = 0;
            while !stop.load(Ordering::Relaxed) && claimed.fetch_add(1, Ordering::Relaxed) < LIMIT {
                let Some(ok) = timeout(Duration::from_secs(25), source.forward(target)).await??
                else {
                    break;
                };
                delivered += usize::from(ok);
            }
            Ok::<usize, Error>(delivered)
        })
        .buffer_unordered(parallelism);
    let mut total = Ok(0);
    while let Some(n) = tasks.next().await {
        total = total.and_then(|t| n.map(|v| t + v));
    }
    total
}

pub async fn command(args: &[String]) -> Result<()> {
    let watch = args.len() == 2 && args[1] == "--watch";
    let action = args.first().map(String::as_str);
    if !matches!((action, args.len()), (Some("relay" | "status"), 1))
        && !(action == Some("relay") && watch)
    {
        return Err(Error::other(
            "usage: queuecumber outbox migrate | status | relay [--watch]",
        ));
    }

    let size = std::env::var("QUEUECUMBER_RELAY_CONCURRENCY")
        .unwrap_or_else(|_| "1".into())
        .parse::<usize>()
        .ok()
        .filter(|n| (1..=MAX_IN_FLIGHT).contains(n))
        .ok_or_else(|| Error::other("QUEUECUMBER_RELAY_CONCURRENCY must be 1..32"))?;

    let backend = (action == Some("relay"))
        .then(backend::configured)
        .transpose()?;
    let source = timeout(Duration::from_secs(10), backend::source()?.outbox(size)).await??;
    let Some(backend) = backend else {
        println!(
            "{}",
            timeout(Duration::from_secs(10), source.status()).await??
        );
        return Ok(());
    };
    let target = timeout(Duration::from_secs(10), backend.target(size)).await??;
    let mut term = signal(SignalKind::terminate())?;
    let mut interrupt = signal(SignalKind::interrupt())?;
    let stopping = AtomicBool::new(false);
    loop {
        let work = batch(source.as_ref(), target.as_ref(), size, &stopping);
        tokio::pin!(work);
        let count = tokio::select! {
            result=&mut work=>match result {Ok(count)=>count,Err(_) if watch=>{eprintln!("outbox delivery interrupted, retrying");0},Err(e)=>return Err(e)},
            _=term.recv()=>{stopping.store(true,Ordering::Relaxed);timeout(Duration::from_secs(15),work).await??},
            _=interrupt.recv()=>{stopping.store(true,Ordering::Relaxed);timeout(Duration::from_secs(15),work).await??}
        };
        if count > 0 || !watch {
            println!("{}", json!({"delivered":count}));
        }
        if !watch || stopping.load(Ordering::Relaxed) {
            return Ok(());
        }
        if count < LIMIT {
            tokio::select! {
                _=term.recv()=>return Ok(()),
                _=interrupt.recv()=>return Ok(()),
                _=sleep(Duration::from_secs(1))=>{}
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use async_trait::async_trait;
    use queuecumber_core::Delivery;
    use serde_json::Value;

    #[derive(Default)]
    struct Memory {
        claims: AtomicUsize,
        active: AtomicUsize,
        peak: AtomicUsize,
        completed: AtomicUsize,
        fail_first: bool,
    }
    #[async_trait]
    impl IntentSource for Memory {
        async fn status(&self) -> Result<Value> {
            Ok(Value::Null)
        }
        async fn forward(&self, target: &dyn StartTarget) -> Result<Option<bool>> {
            let n = self.claims.fetch_add(1, Ordering::Relaxed);
            if n == 0 && self.fail_first {
                tokio::task::yield_now().await;
                return Err(Error::other("source unavailable"));
            }
            Ok(Some(matches!(
                target.submit(&json!(n)).await,
                Delivery::Accepted(_)
            )))
        }
    }
    #[async_trait]
    impl StartTarget for Memory {
        async fn submit(&self, request: &Value) -> Delivery {
            let active = self.active.fetch_add(1, Ordering::Relaxed) + 1;
            self.peak.fetch_max(active, Ordering::Relaxed);
            tokio::task::yield_now().await;
            self.active.fetch_sub(1, Ordering::Relaxed);
            self.completed.fetch_add(1, Ordering::Relaxed);
            if request == &json!(0) {
                Delivery::Review("invalid".into())
            } else {
                Delivery::Accepted(request.to_string())
            }
        }
    }
    #[tokio::test]
    async fn relay_bounds_parallelism_and_counts_only_acknowledgements() {
        let db = Memory::default();
        assert_eq!(
            batch(&db, &db, 3, &AtomicBool::new(false)).await.unwrap(),
            LIMIT - 1
        );
        assert_eq!(db.peak.load(Ordering::Relaxed), 3);
        assert_eq!(batch(&db, &db, 3, &AtomicBool::new(true)).await.unwrap(), 0);
        assert_eq!(db.claims.load(Ordering::Relaxed), LIMIT);
    }
    #[tokio::test]
    async fn relay_finishes_other_deliveries_on_failure() {
        let db = Memory {
            fail_first: true,
            ..Memory::default()
        };
        assert!(batch(&db, &db, 2, &AtomicBool::new(false)).await.is_err());
        assert_eq!(db.completed.load(Ordering::Relaxed), LIMIT - 1);
    }
}
