//! A single supervisor per session. Each reader has one bounded, coalescing
//! assignment channel. Only the supervisor claims and renews, never the driver.
use super::{Program, Registry, json, policy::Policy};
use futures_util::FutureExt;
use queuecumber_core::{journal::Journal, sources::*};
use serde_json::Value;
use std::{
    collections::BTreeMap,
    io::{Error, Result},
    sync::{Arc, atomic::Ordering},
    time::{Duration, Instant},
};
use tokio::{
    sync::watch,
    task::JoinSet,
    time::{sleep, timeout},
};

type Store = Arc<dyn SubscriptionStore>;
type Readers = BTreeMap<String, watch::Sender<Option<Lease>>>;
const DB: Duration = Duration::from_secs(3);
const RENEW: Duration = Duration::from_secs(5);
// Shorter than both session and assignment TTL. Only a confirmed response advances it.
const SAFE: Duration = Duration::from_secs(14);
const MAX_READERS: usize = 32;
mod metrics;
mod reader;
mod reload;
pub use metrics::metrics;
use metrics::*;
#[cfg(all(feature = "source-amqp", feature = "postgresql"))]
pub use reload::operator;

pub struct Runtime {
    store: Store,
    plans: Registry,
    policy: Arc<Policy>,
    replica: Option<String>,
    path: std::path::PathBuf,
    queue: String,
    session: String,
    capacity: usize,
    registration: Value,
    projections: Arc<tokio::sync::Semaphore>,
    #[cfg(feature = "source-amqp")]
    open: tokio::sync::Semaphore,
}
async fn control(store: &Store, op: &str, j: Value) -> Result<Value> {
    timeout(DB, store.control(op, &j))
        .await
        .map_err(|_| Error::other("subscription control timeout"))?
}
fn invalid() -> Error {
    Error::other("invalid subscription policy or manifest")
}
pub const BUFFER_MIB: u64 = 64;
#[derive(Debug, Clone, Copy, serde::Serialize)]
pub struct Limits {
    pub capacity: usize,
    pub parallel_open: usize,
    pub parallel_projection: usize,
    buffer_budget_mib: u64,
    prefetch: usize,
    max_body_bytes: usize,
    reason: &'static str,
}
impl Limits {
    pub fn configured(memory: Option<u64>, cpu: f64) -> Self {
        let requested = std::env::var("QUEUECUMBER_SUBSCRIPTION_CAPACITY")
            .ok()
            .map_or(MAX_READERS, |s| s.parse().unwrap_or(0));
        Self::new(memory, cpu, requested)
    }
    fn new(memory: Option<u64>, cpu: f64, requested: usize) -> Self {
        // Reserve headroom for two 8 MiB evaluation budgets. The remainder
        // covers one body, headers and projected result per reader.
        let budget = memory.unwrap_or(28).min(BUFFER_MIB);
        let max_by_memory = (budget.saturating_sub(16) * 2 / 3) as usize;
        let capacity = requested.min(MAX_READERS).min(max_by_memory);
        let reason = if memory.is_none() && capacity == max_by_memory {
            "unknown_memory"
        } else if capacity < requested && capacity < MAX_READERS {
            "memory"
        } else if requested < MAX_READERS {
            "configured"
        } else {
            "reader_limit"
        };
        Self {
            capacity,
            parallel_open: capacity.min(8),
            parallel_projection: capacity.min(if cpu >= 2.0 { 2 } else { 1 }),
            buffer_budget_mib: budget,
            prefetch: 1,
            max_body_bytes: json::MAX_BODY,
            reason,
        }
    }

    // Charge all channels for the widest installed plan, even if the driver
    // has already buffered deliveries that the supervisor has not polled.
    fn with_width(mut self, width: usize) -> Self {
        let slots = (self.buffer_budget_mib.saturating_sub(16) * 2 / 3) as usize;
        let capacity = slots / width;
        if capacity < self.capacity {
            self.capacity = capacity;
            self.parallel_open = self.parallel_open.min(capacity);
            self.reason = "delivery_credits";
        }
        self.prefetch = width;
        self
    }
}

pub fn enabled() -> bool {
    std::env::var_os("QUEUECUMBER_SUBSCRIPTION_POLICY").is_some()
        && std::env::var("QUEUECUMBER_SUBSCRIPTIONS").as_deref() != Ok("0")
        && std::env::var_os("STANDBY").is_none()
}
pub struct Setup {
    pub limits: Limits,
    only: bool,
    plans: Registry,
    catalog: Value,
}

/// The CLI preview and a running worker use the same validated plan and budget.
pub async fn setup(only: bool, limits: Limits) -> Result<Option<Setup>> {
    if !enabled() {
        if only {
            return Err(invalid());
        }
        return Ok(None);
    }
    if only && std::env::var_os("QUEUECUMBER_CATALOG_FILE").is_none() {
        return Err(invalid());
    }
    let catalog = crate::catalog::raw().await.map_err(|_| invalid())?;
    let mut plans = Registry::default();
    plans
        .install(&catalog)
        .map_err(|e| Error::other(format!("{} {} {}", e.definition, e.path, e.code)))?;
    if plans.plans.is_empty() {
        return if only { Err(invalid()) } else { Ok(None) };
    }
    let width = plans
        .plans
        .values()
        .map(|plan| plan.concurrency)
        .max()
        .unwrap_or(1);
    let limits = limits.with_width(width);
    if limits.capacity == 0 {
        return Err(invalid());
    }
    Ok(Some(Setup {
        limits,
        only,
        plans,
        catalog,
    }))
}

pub async fn prepare(
    db: &dyn Journal,
    session: &str,
    setup: Option<Setup>,
) -> Result<Option<Arc<Runtime>>> {
    let Some(Setup {
        limits,
        only,
        plans,
        catalog,
    }) = setup
    else {
        return Ok(None);
    };
    let cap = limits.capacity;
    let path = std::path::PathBuf::from(
        std::env::var_os("QUEUECUMBER_SUBSCRIPTION_POLICY").ok_or_else(invalid)?,
    );
    let policy = reload::read(&path).await.map_err(|_| invalid())?;
    reload::check(&policy)
        .await
        .map_err(|_| Error::other("subscription provider unavailable"))?;
    let replica = std::env::var("QUEUECUMBER_SUBSCRIPTION_REPLICA").ok();
    if replica.is_some() != policy.version.is_some()
        || replica.as_deref().is_some_and(|id| !super::valid_name(id))
    {
        return Err(invalid());
    }
    let queue = std::env::var("QUEUECUMBER_QUEUE").unwrap_or_else(|_| "default".into());
    let build = std::env::var("QUEUECUMBER_BUILD").unwrap_or_else(|_| "001".into());
    if catalog["build"] != build {
        return Err(invalid());
    }
    let mut registration = json!({
        "session": session, "build": build, "queue": queue,
        "plans": catalog["subscriptions"], "capacity": cap,
        "scopes": policy.scopes(),
        "role": if only { "subscriptions" } else { "combined" }
    });
    if let Some(id) = &replica {
        registration["replica"] = json!(id);
        registration["version"] = json!(policy.version);
        registration["digest"] = json!(policy.digest);
    }
    let store = db.subscriptions().ok_or_else(invalid)?;
    let starts = plans.plans.values().any(|program| {
        program
            .rules
            .iter()
            .any(|rule| matches!(rule.action, super::Action::Start { .. }))
    });
    let supported = timeout(DB, store.capabilities())
        .await
        .map_err(|_| invalid())??;
    if !supported.signals || starts && !supported.starts {
        return Err(Error::other(
            "managed subscriptions require an upgraded journal and worker grants",
        ));
    }
    CAPACITY.store(cap as u64, Ordering::Relaxed);
    eprintln!(
        "subscriptions capacity={cap} prefetch={} max_open={} max_body_bytes={}",
        limits.prefetch,
        limits.parallel_open,
        json::MAX_BODY
    );
    Ok(Some(Arc::new(Runtime {
        store,
        plans,
        policy: Arc::new(policy),
        replica,
        path,
        queue,
        session: session.into(),
        capacity: cap,
        registration,
        projections: Arc::new(tokio::sync::Semaphore::new(limits.parallel_projection)),
        #[cfg(feature = "source-amqp")]
        open: tokio::sync::Semaphore::new(limits.parallel_open),
    })))
}

#[derive(Clone)]
struct Lease {
    policy: Arc<Policy>,
    owner: Arc<OwnershipToken>,
    row: Arc<Value>,
    program: Arc<Program>,
    wait: Duration,
    expires: Instant,
}
impl Lease {
    fn token(&self) -> &Value {
        &self.row["token"]
    }
    fn key(&self) -> String {
        let t = self.token();
        json!([t["namespace"], t["tenant"], t["id"]]).to_string()
    }
    fn valid(&self) -> bool {
        Instant::now() < self.expires
    }
    fn compatible(&self, other: &Self) -> bool {
        self.token()["incarnation"] == other.token()["incarnation"]
            && self.policy.digest == other.policy.digest
            && self.row["restart"] == other.row["restart"]
            && self.program.plan["source"] == other.program.plan["source"]
            && self.program.concurrency == other.program.concurrency
            && ["endpoint", "credential"]
                .iter()
                .all(|k| self.row["config"][k] == other.row["config"][k])
    }
}
impl Runtime {
    pub async fn register(&self) -> Result<()> {
        let reply = control(&self.store, "register", self.registration.clone()).await?;
        if reply["ok"] != true
            || (self.replica.is_some()
                && (reply["managed"] != true || !self.confirm(&self.policy).await))
        {
            return Err(invalid());
        }
        Ok(())
    }
    pub async fn run(
        self: Arc<Self>,
        mut stop: watch::Receiver<bool>,
        mut ready: watch::Receiver<bool>,
    ) -> Result<()> {
        let mut changes = self.store.changes();
        let mut active = reload::Active {
            policy: self.policy.clone(),
            confirmed: true,
            uncertain: false,
        };
        let candidate = self.candidate(active.confirmed_digest());
        tokio::pin!(candidate);
        let mut readers = Readers::new();
        let mut tasks = JoinSet::new();
        let mut renew = tokio::time::interval_at(tokio::time::Instant::now() + RENEW, RENEW);
        renew.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
        let mut discover = true;
        let mut retry_at = tokio::time::Instant::now();
        while !*stop.borrow() {
            let awaiting = *changes.borrow();
            AWAITING_OWNER.store(awaiting, Ordering::Relaxed);
            // A released or SKIP LOCKED row can stay available without another
            // notification. Retry once per worker with room, never per reader.
            let can_retry = !active.uncertain
                && *ready.borrow()
                && awaiting > 0
                && readers.len() < self.capacity;
            if (discover && !active.uncertain && *ready.borrow())
                || (can_retry && retry_at <= tokio::time::Instant::now())
            {
                let reconcile = discover;
                discover = false;
                if self
                    .discover(&mut readers, &mut tasks, &stop, reconcile, &active.policy)
                    .await
                    .is_err()
                {
                    sleep(Duration::from_millis(500)).await;
                    discover = true;
                }
                retry_at = tokio::time::Instant::now()
                    + Duration::from_millis(rand::random_range(5_000..=9_000));
            }
            ACTIVE.store(readers.len() as u64, Ordering::Relaxed);
            tokio::select! {
                biased;
                _ = stop.changed() => break,
                _ = renew.tick(), if !readers.is_empty() => {
                    discover |= self.renew(&mut readers).await.is_err();
                }
                checked = &mut candidate, if self.replica.is_some() => {
                    discover |= self.reload(&mut active, checked).await;
                    candidate.set(self.candidate(active.confirmed_digest()));
                }
                Some(result) = tasks.join_next() => {
                    readers.remove(&result.map_err(Error::other)?);
                    discover = true;
                }
                _ = ready.changed() => discover = true,
                _ = changes.changed() => discover = true,
                _ = tokio::time::sleep_until(retry_at), if can_retry => {}
                _ = sleep(Duration::from_secs(1)), if discover && *ready.borrow() => {}
            }
        }
        let _ = timeout(Duration::from_secs(30), async {
            while !tasks.is_empty() {
                tokio::select! {
                    _ = renew.tick() => {
                        let _ = self.renew(&mut readers).await;
                    }
                    Some(result) = tasks.join_next() => {
                        if let Ok(key) = result {
                            readers.remove(&key);
                        }
                    }
                }
            }
        })
        .await;
        ACTIVE.store(0, Ordering::Relaxed);
        Ok(())
    }

    async fn discover(
        self: &Arc<Self>,
        readers: &mut Readers,
        tasks: &mut JoinSet<String>,
        stop: &watch::Receiver<bool>,
        reconcile: bool,
        policy: &Arc<Policy>,
    ) -> Result<()> {
        let known: Vec<_> = readers
            .values()
            .filter_map(|s| {
                s.borrow()
                    .as_ref()
                    .map(|l| l.token()["assignment_id"].clone())
            })
            .collect();
        let start = Instant::now();
        let response = control(
            &self.store,
            "claim",
            json!({"session":self.session,"known":known}),
        )
        .await?;
        let Value::Array(rows) = response else {
            return Err(invalid());
        };
        for row in rows {
            let rule = policy.binding(&row, &self.queue).ok_or_else(invalid)?;
            let plan = (
                row["name"].as_str().ok_or_else(invalid)?.to_owned(),
                row["version"].as_str().ok_or_else(invalid)?.to_owned(),
            );
            let program = self
                .plans
                .plans
                .get(&plan)
                .filter(|p| rule.allows(p))
                .ok_or_else(invalid)?;
            let lease = Lease {
                policy: policy.clone(),
                owner: Arc::new(
                    serde_json::from_value(row["token"].clone()).map_err(|_| invalid())?,
                ),
                row: Arc::new(row),
                program: program.clone(),
                wait: Duration::from_millis(rule.wait_ms),
                expires: start + SAFE,
            };
            let key = lease.key();
            if let Some(tx) = readers.get(&key) {
                tx.send_replace(Some(lease));
                continue;
            }
            let (tx, rx) = watch::channel(Some(lease));
            readers.insert(key.clone(), tx);
            let runtime = self.clone();
            let stopped = stop.clone();
            tasks.spawn(async move {
                // A failed reader must not unwind the workflow scheduler.
                let task = std::panic::AssertUnwindSafe(runtime.reader(rx, stopped));
                if task.catch_unwind().await.is_err() {
                    count(&FAILED);
                    sleep(Duration::from_secs(1)).await;
                }
                key
            });
        }
        if reconcile && !readers.is_empty() {
            self.renew(readers).await?
        }
        Ok(())
    }
    async fn renew(&self, readers: &mut Readers) -> Result<()> {
        let tokens: Vec<_> = readers
            .values()
            .filter_map(|s| s.borrow().as_ref().map(|l| l.token().clone()))
            .collect();
        if tokens.is_empty() {
            return Ok(());
        }
        let start = Instant::now();
        let renewed = control(
            &self.store,
            "renew",
            json!({"session":self.session,"tokens":tokens}),
        )
        .await?;
        let ids = renewed.as_array().ok_or_else(invalid)?;
        for tx in readers.values() {
            tx.send_modify(|current| {
                if let Some(l) = current {
                    if l.valid() && ids.contains(&l.token()["assignment_id"]) {
                        l.expires = start + SAFE;
                        count(&RENEWED)
                    } else {
                        *current = None
                    }
                }
            });
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn ac25_plan_reserves_buffers_and_limits_parallelism() {
        let limits = Limits::new(Some(64), 8.0, 100);
        assert_eq!(
            (
                limits.capacity,
                limits.parallel_open,
                limits.parallel_projection
            ),
            (32, 8, 2)
        );
        let wider = limits.with_width(8);
        assert_eq!(
            (wider.capacity, wider.parallel_open, wider.prefetch),
            (4, 4, 8)
        );
        assert_eq!(wider.reason, "delivery_credits");
        assert_eq!(Limits::new(None, 1.0, 32).with_width(4).capacity, 2);
        assert_eq!(Limits::new(Some(64), 1.0, 3).with_width(4).capacity, 3);
        let limits = Limits::new(Some(18), 0.5, 20);
        assert_eq!(
            (
                limits.capacity,
                limits.parallel_open,
                limits.parallel_projection
            ),
            (1, 1, 1)
        );
        assert_eq!(Limits::new(Some(16), 1.0, 10).capacity, 0);
        assert_eq!(Limits::new(None, 1.0, 12).capacity, 8);
        assert_eq!(Limits::new(Some(1024), 1.0, 5).capacity, 5);
    }
}
