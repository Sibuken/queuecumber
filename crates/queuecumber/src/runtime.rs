use crate::{executor::Executor, health, wire::check};
use queuecumber_core::journal::{
    Claim, Journal, LeasePolicy, MAX_CLAIM_BATCH, Mode, Owner, Session, WorkerInfo,
};
use serde_json::json;
use std::sync::Arc;
use std::{
    collections::{BTreeMap, VecDeque},
    env,
    io::{Error, Result},
    time::{Duration, Instant},
};
use tokio::{
    signal::unix::{SignalKind, signal},
    sync::{mpsc, oneshot, watch},
    task::JoinSet,
    time::{sleep, timeout},
};

pub fn fault(name: &str) -> bool {
    env::var_os("QC_TEST").is_some() && std::path::Path::new("/tmp").join(name).exists()
}

fn duration(key: &str, default: u64) -> Result<Duration> {
    let ms = env::var(key).map_or(Ok(default), |v| v.parse().map_err(|_| Error::other(key)))?;
    if ms == 0 {
        return Err(Error::other(key));
    }
    Ok(Duration::from_millis(ms))
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, serde::Deserialize)]
#[serde(untagged)]
enum PoolConfig {
    Count(usize),
    Detailed {
        processes: usize,
        #[serde(default = "default_slots")]
        slots: usize,
    },
}

fn default_slots() -> usize {
    1
}

#[derive(Clone, Debug, PartialEq, Eq)]
struct ProcessSpec {
    pool: String,
    slots: usize,
    lazy: bool,
}

fn pools(init: &Session) -> Result<Vec<ProcessSpec>> {
    let counts: BTreeMap<String, PoolConfig> = if let Ok(raw) = env::var("QUEUECUMBER_POOLS") {
        serde_json::from_str(&raw).map_err(|_| Error::other("QUEUECUMBER_POOLS"))?
    } else {
        BTreeMap::new()
    };
    build_pool_specs(init, counts)
}

fn build_pool_specs(
    init: &Session,
    mut counts: BTreeMap<String, PoolConfig>,
) -> Result<Vec<ProcessSpec>> {
    let defs = init
        .catalog
        .as_object()
        .ok_or(Error::other("missing catalog"))?;
    for def in defs.values() {
        let pool = def["pool"].as_str().ok_or(Error::other("missing pool"))?;
        counts.entry(pool.into()).or_insert(PoolConfig::Count(1));
    }
    let mut specs = vec![];
    let mut total_slots = 0usize;
    for (pool, cfg) in counts {
        if !defs.values().any(|d| d["pool"] == pool) {
            return Err(Error::other("invalid pool capacity"));
        }
        let (proc_count, slots, lazy) = match cfg {
            PoolConfig::Count(n) => {
                if n > 16 {
                    return Err(Error::other("invalid pool capacity"));
                }
                // Preserve ADR-002 semantics: integer counts run 1 slot per process.
                (n.max(1), 1, n == 0)
            }
            PoolConfig::Detailed { processes, slots } => {
                if slots == 0 || slots > 16 || (slots > 1 && pool != "async_io") {
                    return Err(Error::other("invalid pool capacity"));
                }
                let proc_count = processes.max(1);
                if proc_count.checked_mul(slots).is_none_or(|cap| cap > 16) {
                    return Err(Error::other("invalid pool capacity"));
                }
                (proc_count, slots, processes == 0)
            }
        };
        total_slots += proc_count * slots;
        specs.extend(std::iter::repeat_n(
            ProcessSpec { pool, slots, lazy },
            proc_count,
        ));
    }
    if total_slots > 32 {
        return Err(Error::other("slot limit"));
    }
    Ok(specs)
}

// Stop locally if DB confirmation cannot arrive within the last known lease.
// The database still decides which completion can be committed.
#[derive(Debug)]
pub(crate) struct Job {
    pub(crate) request: Claim,
    pub(crate) claimed: Instant,
}
pub(crate) async fn renew_lease(
    db: &dyn Journal,
    owner: &Owner,
    policy: LeasePolicy,
    mut confirmed: Instant,
) -> Error {
    loop {
        let remaining = policy.duration.saturating_sub(confirmed.elapsed());
        sleep(policy.renew_after.min(remaining)).await;
        let remaining = policy.duration.saturating_sub(confirmed.elapsed());
        if remaining.is_zero() {
            return Error::other("lease confirmation expired");
        }
        let sent = Instant::now();
        let result = timeout(Duration::from_secs(3).min(remaining), async {
            db.renew(owner).await
        })
        .await;
        match result {
            Ok(Ok(true)) => {
                confirmed = sent;
                println!("renew {}", owner.token.attempt_id);
            }
            Ok(Ok(_)) => return Error::other("lease lost"),
            _ => eprintln!("renew unavailable {}", owner.token.attempt_id),
        }
    }
}

pub(crate) enum Event {
    Available(usize, oneshot::Sender<Job>),
    Failed(usize),
    Restart,
}
struct Slot {
    pool: String,
    offer: Option<oneshot::Sender<Job>>,
    warm: bool,
    lazy: bool,
}
impl Slot {
    fn available(&self) -> bool {
        self.offer.as_ref().is_some_and(|o| !o.is_closed())
    }
}
struct Process {
    db: Arc<dyn Journal>,
    index: usize,
    pool: String,
    slots: usize,
    slot_indices: Vec<usize>,
    events: mpsc::Sender<Event>,
    stop: watch::Receiver<bool>,
}
impl Process {
    async fn supervise(mut self, init: Session, lazy: bool) -> Result<()> {
        if lazy {
            let queue = env::var("QUEUECUMBER_QUEUE").unwrap_or_else(|_| "default".into());
            let build = env::var("QUEUECUMBER_BUILD").unwrap_or_else(|_| "001".into());
            loop {
                let demand = self.db.demand(&queue, &self.pool, &build);
                tokio::select! {
                    _=self.stop.changed()=>return Ok(()),
                    result=timeout(Duration::from_secs(3),demand)=>match result{
                        Ok(Ok(true))=>break,
                        Ok(Ok(false))=>{},
                        _=>{},
                    }
                }
                sleep(Duration::from_millis(500)).await;
                if *self.stop.borrow() {
                    return Ok(());
                }
            }
        }

        let mut failures = VecDeque::new();
        loop {
            if *self.stop.borrow() {
                return Ok(());
            }
            let result = timeout(
                Duration::from_secs(10),
                Executor::start(&self.pool, self.slots, &init, Some(self.db.clone()), false),
            )
            .await;
            let error = match result {
                Ok(Ok(mut ex)) => {
                    match ex
                        .serve(
                            self.db.clone(),
                            &self.slot_indices,
                            &self.events,
                            &mut self.stop,
                        )
                        .await
                    {
                        Ok(()) => return Ok(()),
                        Err(e) => {
                            eprintln!(
                                "executor failed pool={} pid={} error={e}",
                                self.pool,
                                ex.pid()
                            );
                            ex.kill().await;
                            e
                        }
                    }
                }
                Ok(Err(e)) => e,
                Err(e) => Error::other(e),
            };
            if error.to_string().contains("loop heartbeat timeout") {
                health::loop_blocked();
            }
            eprintln!(
                "process failure pool={} index={} reason={error}",
                self.pool, self.index
            );
            for &slot_idx in &self.slot_indices {
                self.events
                    .send(Event::Failed(slot_idx))
                    .await
                    .map_err(Error::other)?;
            }
            if *self.stop.borrow() {
                return Err(error);
            }
            let now = Instant::now();
            failures.push_back(now);
            while failures
                .front()
                .is_some_and(|t| now.duration_since(*t) > Duration::from_secs(60))
            {
                failures.pop_front();
            }
            if failures.len() >= 4 {
                eprintln!("restart limit pool={} index={}", self.pool, self.index);
                return Ok(());
            }
            let ms = (100u64 << failures.len()) + rand::random_range(0..100);
            eprintln!("backoff pool={} ms={ms}", self.pool);
            tokio::select! {_=self.stop.changed()=>return Ok(()),_=sleep(Duration::from_millis(ms))=>{}}
            self.events
                .send(Event::Restart)
                .await
                .map_err(Error::other)?;
        }
    }
}

struct Scheduler {
    slots: Vec<Slot>,
    session: String,
    build: String,
    registered: bool,
    stopping: bool,
}
impl Scheduler {
    async fn scan(&mut self, db: &dyn Journal) -> Result<Duration> {
        let mut slots = BTreeMap::new();
        for slot in self.slots.iter().filter(|s| s.warm) {
            *slots.entry(slot.pool.clone()).or_insert(0usize) += 1;
        }
        let worker = WorkerInfo {
            queue: env::var("QUEUECUMBER_QUEUE").unwrap_or_else(|_| "default".into()),
            node: env::var("NODE").unwrap_or_default(),
            session: self.session.clone(),
            build: self.build.clone(),
            active: env::var_os("STANDBY").is_none(),
            slots,
            ready: self.slots.iter().all(|s| s.warm || s.lazy) && !self.stopping,
        };
        let mut free = Vec::new();
        if !self.stopping {
            for slot in self.slots.iter().filter(|s| s.available()) {
                if !free.contains(&slot.pool) {
                    free.push(slot.pool.clone());
                }
            }
        }
        let status = db.scan(&worker, !self.registered, &free).await?;
        self.registered = true;
        if self.stopping && status.mode == Mode::Serving {
            db.drain(&self.session, status.generation).await?;
        }
        self.stopping |= status.mode != Mode::Serving;
        if self.stopping || !status.admit {
            return Ok(Duration::from_secs(1));
        }
        let mut delay = Duration::from_millis(status.delay_ms).min(Duration::from_secs(1));
        for pool in free.iter().filter(|pool| status.pools.contains(pool)) {
            loop {
                // Capture specific offers before the transaction. A replacement
                // process cannot inherit a lease granted to a dead executor.
                let offers: Vec<_> = self
                    .slots
                    .iter_mut()
                    .filter(|s| s.pool == *pool && s.available())
                    .take(MAX_CLAIM_BATCH)
                    .collect();
                let capacity = offers.len();
                if capacity == 0 {
                    break;
                }
                let claimed = Instant::now();
                let jobs = db.claim(&self.session, pool, capacity).await?;
                let count = jobs.len();
                check(count <= capacity && jobs.iter().all(|j| j.owner.session == self.session))?;
                let mut unsent = Vec::new();
                // Deliver every committed job before awaiting any recovery write.
                for (slot, request) in offers.into_iter().zip(jobs) {
                    println!("dispatch {} {}", self.session, json!(request.owner.token));
                    let offer = slot.offer.take().expect("checked free slot");
                    if let Err(job) = offer.send(Job { request, claimed }) {
                        slot.warm = false;
                        if pool != "workflow" {
                            unsent.push(job.request);
                        }
                    }
                }
                for j in unsent {
                    db.finish(&j.owner, j.base, &json!({"not_sent":true}))
                        .await?;
                }
                if count < capacity {
                    // A miss affects all remaining slots in this pool.
                    delay = delay.min(Duration::from_millis(5));
                    break;
                }
                if capacity < MAX_CLAIM_BATCH {
                    break;
                }
            }
        }
        Ok(delay)
    }
}

pub async fn worker(db: Arc<dyn Journal>) -> Result<()> {
    db.lease_policy().validate()?;
    let (health, snapshot) = health::start().await?;
    let warn = duration("QUEUECUMBER_DRAIN_WARN_MS", 300000)?;
    let budget = duration("QUEUECUMBER_TERMINATION_MS", 50000)?;
    let mut shutdown = signal(SignalKind::terminate())?;
    let connecting = Instant::now();
    let init = loop {
        tokio::select! {
        _=shutdown.recv()=>return Ok(()),
        result=timeout(Duration::from_secs(3),db.init())=>match result {
        Ok(Ok(init))=>break init,
        Ok(Err(e)) if e.kind()==std::io::ErrorKind::InvalidData=>return Err(e),
        _=>{}
        }
        }
        health.send_modify(|h| h.updated = Instant::now());
        sleep(Duration::from_millis(500)).await;
    };
    eprintln!(
        "worker db_connected elapsed_us={}",
        connecting.elapsed().as_micros()
    );

    let mut scheduler = Scheduler {
        slots: vec![],
        session: init.session.clone(),
        build: env::var("QUEUECUMBER_BUILD").unwrap_or_else(|_| "001".into()),
        registered: false,
        stopping: false,
    };
    let (wake, mut notifications) = watch::channel(false);
    let listener_db = db.clone();
    let session = init.session.clone();
    let mut listener = tokio::spawn(async move {
        tokio::select! {
            result=listener_db.listen(&session, wake) => result,
            _=listener_db.maintain(&session, snapshot) => Err(Error::other("maintenance stopped")),
        }
    });
    loop {
        tokio::select! {
            _ = shutdown.recv() => return Ok(()),
            result = notifications.changed() => { result.map_err(Error::other)?; break; },
            _ = sleep(Duration::from_secs(1)) => health.send_modify(|h|h.updated=Instant::now()),
        }
    }
    let (tx, mut rx) = mpsc::channel(128);
    let (stop, _) = watch::channel(false);
    let mut tasks = JoinSet::new();
    for (index, spec) in pools(&init)?.into_iter().enumerate() {
        let start = scheduler.slots.len();
        let slot_indices: Vec<usize> = (start..start + spec.slots).collect();
        for _ in 0..spec.slots {
            scheduler.slots.push(Slot {
                pool: spec.pool.clone(),
                offer: None,
                warm: false,
                lazy: spec.lazy,
            });
        }
        let process = Process {
            db: db.clone(),
            index,
            pool: spec.pool,
            slots: spec.slots,
            slot_indices,
            events: tx.clone(),
            stop: stop.subscribe(),
        };
        tasks.spawn(process.supervise(init.clone(), spec.lazy));
    }
    let mut draining = None;
    let mut warned = false;
    let mut terminated = None;
    loop {
        let scan = scheduler.scan(db.as_ref());
        let remaining = terminated.map_or(Duration::MAX, |t: Instant| {
            budget.saturating_sub(t.elapsed())
        });
        if remaining.is_zero() {
            return Err(Error::other("termination budget exhausted"));
        }
        let scan = timeout(Duration::from_secs(3).min(remaining), scan).await;
        let mut connection_ok = matches!(scan, Ok(Ok(_)));
        let delay = match scan {
            Ok(Ok(d)) => d,
            _ => {
                eprintln!("database unavailable session={}", scheduler.session);
                Duration::from_millis(500)
            }
        };
        if scheduler.stopping {
            let start = draining.get_or_insert_with(|| {
                println!("DRAINING {}", scheduler.session);
                stop.send_replace(true);
                Instant::now()
            });
            if start.elapsed() >= warn && !warned {
                warned = true;
                eprintln!("drain warning {}", scheduler.session)
            }
            if tasks.is_empty() && connection_ok {
                if matches!(
                    timeout(
                        Duration::from_secs(1).min(remaining),
                        db.drained(&scheduler.session)
                    )
                    .await,
                    Ok(Ok(true))
                ) {
                    println!("DRAINED {}", scheduler.session);
                    return Ok(());
                }
                connection_ok = false;
            }
        }
        health.send_modify(|h| {
            h.updated = Instant::now();
            h.ready = connection_ok
                && !scheduler.stopping
                && scheduler.slots.iter().all(|s| s.warm || s.lazy);
            if h.ready && !h.started {
                println!("ready {}", scheduler.session);
            }
            h.started |= h.ready;
            h.available = scheduler.slots.iter().filter(|s| s.offer.is_some()).count();
            h.busy = scheduler
                .slots
                .iter()
                .filter(|s| s.warm && s.offer.is_none())
                .count();
        });
        let remaining = terminated.map_or(Duration::MAX, |t: Instant| {
            budget.saturating_sub(t.elapsed())
        });
        if remaining.is_zero() {
            return Err(Error::other("termination budget exhausted"));
        }
        tokio::select! {
            biased;
            _ = shutdown.recv() => {
                scheduler.stopping = true;
                terminated.get_or_insert_with(Instant::now);
                health.send_modify(|h| h.ready = false);
            },
            result = &mut listener => return result?,
            Some(join) = tasks.join_next() => join??,
            Some(first) = rx.recv() => {
                // Collect already waiting offers without delaying a lone slot.
                let pending = rx.len();
                let queued = std::iter::from_fn(|| rx.try_recv().ok()).take(pending);
                for event in std::iter::once(first).chain(queued) {
                    match event {
                        Event::Available(i, offer) => {
                            scheduler.slots[i].offer = Some(offer);
                            scheduler.slots[i].warm = true;
                            scheduler.slots[i].lazy = false;
                        }
                        Event::Failed(i) => {
                            scheduler.slots[i].offer = None;
                            scheduler.slots[i].warm = false;
                        }
                        Event::Restart => health.send_modify(|h| h.restarts += 1),
                    }
                }
            },
            _ = notifications.changed() => {},
            _ = sleep(delay.min(remaining)) => {}
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn test_catalog() -> Session {
        Session {
            session: "00000000-0000-4000-8000-000000000001".into(),
            catalog: json!({
                "wf": {"pool": "workflow"},
                "io": {"pool": "async_io"},
                "iso": {"pool": "isolated"},
                "blk": {"pool": "blocking_io"},
            }),
        }
    }

    #[test]
    fn pools_preserves_integer_count_single_slot_isolation() {
        let init = test_catalog();
        let mut counts = BTreeMap::new();
        counts.insert("workflow".to_string(), PoolConfig::Count(2));
        counts.insert("async_io".to_string(), PoolConfig::Count(2));
        counts.insert("isolated".to_string(), PoolConfig::Count(3));
        counts.insert("blocking_io".to_string(), PoolConfig::Count(2));
        let specs = build_pool_specs(&init, counts).unwrap();
        for (pool, expected) in [
            ("workflow", 2),
            ("async_io", 2),
            ("isolated", 3),
            ("blocking_io", 2),
        ] {
            let group: Vec<_> = specs.iter().filter(|s| s.pool == pool).collect();
            assert_eq!(group.len(), expected);
            assert!(group.iter().all(|s| s.slots == 1 && !s.lazy));
        }
    }

    #[test]
    fn pools_supports_explicit_multislot_async_io() {
        let init = test_catalog();
        let counts: BTreeMap<String, PoolConfig> = serde_json::from_str(
            r#"{"workflow":1,"async_io":{"processes":1,"slots":4},"isolated":1}"#,
        )
        .unwrap();
        let specs = build_pool_specs(&init, counts).unwrap();
        let async_io: Vec<_> = specs.iter().filter(|s| s.pool == "async_io").collect();
        assert_eq!(async_io.len(), 1);
        assert_eq!(async_io[0].slots, 4);
        assert!(!async_io[0].lazy);

        let mut multi = BTreeMap::new();
        multi.insert(
            "async_io".to_string(),
            PoolConfig::Detailed {
                processes: 2,
                slots: 4,
            },
        );
        let specs = build_pool_specs(&init, multi).unwrap();
        let async_io: Vec<_> = specs.iter().filter(|s| s.pool == "async_io").collect();
        assert_eq!(async_io.len(), 2);
        assert!(async_io.iter().all(|s| s.slots == 4 && !s.lazy));
    }

    #[test]
    fn pools_handles_zero_and_rejects_multislot_for_other_pools() {
        let init = test_catalog();
        let mut counts = BTreeMap::new();
        counts.insert("async_io".to_string(), PoolConfig::Count(0));
        let specs = build_pool_specs(&init, counts).unwrap();
        let async_io: Vec<_> = specs.iter().filter(|s| s.pool == "async_io").collect();
        assert_eq!(async_io.len(), 1);
        assert_eq!(async_io[0].slots, 1);
        assert!(async_io[0].lazy);

        let mut lazy_mux = BTreeMap::new();
        lazy_mux.insert(
            "async_io".to_string(),
            PoolConfig::Detailed {
                processes: 0,
                slots: 4,
            },
        );
        let specs = build_pool_specs(&init, lazy_mux).unwrap();
        let async_io: Vec<_> = specs.iter().filter(|s| s.pool == "async_io").collect();
        assert_eq!(async_io.len(), 1);
        assert_eq!(async_io[0].slots, 4);
        assert!(async_io[0].lazy);

        for pool in ["workflow", "isolated", "blocking_io"] {
            let mut bad = BTreeMap::new();
            bad.insert(
                pool.to_string(),
                PoolConfig::Detailed {
                    processes: 1,
                    slots: 2,
                },
            );
            assert!(build_pool_specs(&init, bad).is_err());
        }
    }
}
