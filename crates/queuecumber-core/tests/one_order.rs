//! Single-process contract exercise for the backend guide. No persistent storage.
//! The fixed IDs and catalog are only for a single synthetic workflow run.
use async_trait::async_trait;
use queuecumber_core::{LogBatch, LogSink, backend::Backend, journal::*};
use serde_json::{Value, json};
use std::{
    io::{Error, ErrorKind, Result},
    sync::{Arc, Mutex},
    time::{Duration, Instant},
};
use tokio::sync::watch;

const SESSION: &str = "00000000-0000-4000-8000-000000000001";
const HANDLER: &str = "orders.ship.v1";

pub struct OneOrder;
impl Backend for OneOrder {
    fn name(&self) -> &'static str {
        "one-order"
    }
    fn worker(&self) -> Result<Arc<dyn Journal>> {
        let manifest: Value = serde_json::from_slice(&std::fs::read("catalog.json")?)?;
        Ok(Arc::new(Store::new(
            manifest["handlers"][HANDLER]["definition"].clone(),
        )?))
    }
}

#[derive(Default)]
struct State {
    epoch: u64,
    lease: Option<(Owner, Instant)>,
    result: Option<Value>,
    draining: bool,
}

struct Store {
    definition: Value,
    state: Mutex<State>,
}

impl Store {
    fn new(definition: Value) -> Result<Self> {
        if definition["pool"] != "workflow" {
            return Err(Error::new(
                ErrorKind::InvalidData,
                "export orders.ship.v1 first",
            ));
        }
        Ok(Self {
            definition,
            state: Mutex::default(),
        })
    }
}
#[async_trait]
impl LogSink for Store {
    async fn store(&self, _batch: &LogBatch) -> Result<()> {
        Ok(())
    }
}

#[async_trait]
impl Journal for Store {
    fn lease_policy(&self) -> LeasePolicy {
        LeasePolicy {
            duration: Duration::from_secs(8),
            renew_after: Duration::from_secs(2),
        }
    }
    async fn init(&self) -> Result<Session> {
        Ok(Session {
            session: SESSION.into(),
            catalog: json!({(HANDLER):self.definition}),
        })
    }
    async fn scan(&self, worker: &WorkerInfo, _: bool, free: &[String]) -> Result<Scan> {
        let mut state = self.state.lock().unwrap();
        if state.result.is_none()
            && state
                .lease
                .as_ref()
                .is_some_and(|(_, until)| *until <= Instant::now())
        {
            state.lease = None;
        }
        let stop = state.draining || state.result.is_some();
        Ok(Scan {
            pools: free.to_vec(),
            delay_ms: 100,
            generation: 1,
            admit: worker.ready && worker.active && !stop,
            mode: if stop { Mode::Draining } else { Mode::Serving },
        })
    }
    async fn drain(&self, _: &str, _: u64) -> Result<()> {
        self.state.lock().unwrap().draining = true;
        Ok(())
    }
    async fn drained(&self, _: &str) -> Result<bool> {
        let state = self.state.lock().unwrap();
        Ok(state.lease.is_none() || state.result.is_some())
    }
    async fn claim(&self, session: &str, pool: &str, capacity: usize) -> Result<Vec<Claim>> {
        assert!((1..=MAX_CLAIM_BATCH).contains(&capacity));
        let mut state = self.state.lock().unwrap();
        if session != SESSION
            || pool != "workflow"
            || state.draining
            || state.result.is_some()
            || state.lease.is_some()
        {
            return Ok(vec![]);
        }
        state.epoch += 1;
        let owner = Owner {
            session: session.into(),
            token: Token {
                namespace: "orders".into(),
                tenant_id: "shop".into(),
                run_id: "00000000-0000-4000-8000-000000000002".into(),
                command_id: "00000000-0000-4000-8000-000000000003".into(),
                attempt_id: format!("00000000-0000-4000-8001-{:012x}", state.epoch),
                step_id: String::new(),
                epoch: state.epoch,
            },
        };
        state.lease = Some((owner.clone(), Instant::now() + self.lease_policy().duration));
        Ok(vec![Claim {
            owner,
            base: 1,
            handler: HANDLER.into(),
            input: json!("BOX-17"),
            history: Some(vec![json!({"seq":1,"event":"WorkflowStarted"})]),
            budget_ms: 30_000,
            previous: None,
            deadline: None,
            effect: None,
            number: None,
            reconcile: false,
        }])
    }
    async fn renew(&self, owner: &Owner) -> Result<bool> {
        let mut state = self.state.lock().unwrap();
        let now = Instant::now();
        if state.result.is_none()
            && let Some((current, until)) = &mut state.lease
            && current == owner
            && *until > now
        {
            *until = now + self.lease_policy().duration;
            return Ok(true);
        }
        Ok(false)
    }
    async fn finish(&self, owner: &Owner, base: u64, outcome: &Value) -> Result<Ack> {
        let mut state = self.state.lock().unwrap();
        let status = match &state.lease {
            None => FinishStatus::Stale,
            Some((current, _)) if current != owner => FinishStatus::Stale,
            _ if base != 1 => FinishStatus::RevisionConflict,
            _ if state.result.as_ref() == Some(outcome) => FinishStatus::Duplicate,
            _ if state.result.is_some() => FinishStatus::Conflict,
            Some((_, until)) if *until <= Instant::now() => FinishStatus::Stale,
            _ => {
                state.result = Some(outcome.clone());
                println!("one-order {outcome}");
                FinishStatus::Committed
            }
        };
        Ok(Ack {
            status,
            revision: state.result.is_some().then_some(2),
        })
    }
    async fn cancel_requested(&self, _: &Owner) -> Result<bool> {
        Ok(false)
    }
    async fn permit(&self, _: &Owner, _: &str, _: &str, _: &str) -> Result<Permit> {
        Ok(Permit::Denied)
    }
    async fn demand(&self, _: &str, pool: &str, _: &str) -> Result<bool> {
        Ok(pool == "workflow")
    }
    async fn listen(&self, _: &str, wake: watch::Sender<bool>) -> Result<()> {
        wake.send_replace(true);
        wake.closed().await;
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    #[tokio::test]
    async fn ac801_reclaim_and_finish_once() {
        let store = Store::new(json!({"pool":"workflow"})).unwrap();
        let old = store
            .claim(SESSION, "workflow", 4)
            .await
            .unwrap()
            .pop()
            .unwrap();
        assert!(
            store
                .claim(SESSION, "workflow", 1)
                .await
                .unwrap()
                .is_empty()
        );
        assert!(store.renew(&old.owner).await.unwrap());
        store.state.lock().unwrap().lease.as_mut().unwrap().1 = Instant::now();
        assert!(!store.renew(&old.owner).await.unwrap());
        let worker = WorkerInfo {
            session: SESSION.into(),
            node: "test".into(),
            queue: "default".into(),
            build: "test".into(),
            active: true,
            ready: true,
            slots: Default::default(),
        };
        store.scan(&worker, false, &[]).await.unwrap();
        let job = store
            .claim(SESSION, "workflow", 4)
            .await
            .unwrap()
            .pop()
            .unwrap();
        assert!(job.owner.token.epoch > old.owner.token.epoch);
        for (owner, base, value, status) in [
            (&old.owner, 1, "late", FinishStatus::Stale),
            (&job.owner, 2, "bad", FinishStatus::RevisionConflict),
            (&job.owner, 1, "BOX-17", FinishStatus::Committed),
            (&job.owner, 1, "BOX-17", FinishStatus::Duplicate),
            (&job.owner, 1, "BOX-18", FinishStatus::Conflict),
        ] {
            assert_eq!(
                store
                    .finish(owner, base, &json!({"success":value}))
                    .await
                    .unwrap()
                    .status,
                status
            );
        }
        assert!(
            store
                .claim(SESSION, "workflow", 1)
                .await
                .unwrap()
                .is_empty()
        );
    }
}
