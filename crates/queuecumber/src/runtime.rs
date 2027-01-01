mod admission;
mod resources;
mod sizing;
use crate::{executor::Executor, health, wire::check};
use queuecumber_core::LogSink;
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
    env::var_os("QC_TEST").is_some()
        && env::var_os("QC_TEST_ROOT")
            .map_or_else(
                || std::path::PathBuf::from("/tmp"),
                std::path::PathBuf::from,
            )
            .join(name)
            .exists()
}

fn duration(key: &str, default: u64) -> Result<Duration> {
    let ms = env::var(key).map_or(Ok(default), |v| v.parse().map_err(|_| Error::other(key)))?;
    if ms == 0 {
        return Err(Error::other(key));
    }
    Ok(Duration::from_millis(ms))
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
    Failed { first: usize, exhausted: bool },
    Restart,
    Pid(usize, Option<u32>),
    Sample(resources::Sample),
}
#[derive(Clone, Copy, PartialEq, Eq, Debug)]
enum SlotState {
    Lazy,
    Starting,
    Warm,
    Parked,
    Waking,
    Failed,
}

struct Slot {
    pool: String,
    offer: Option<oneshot::Sender<Job>>,
    state: SlotState,
    allowed: bool,
    width: usize,
    stop: watch::Sender<bool>,
    pid: Option<u32>,
}
impl Slot {
    fn ready(&self) -> bool {
        matches!(
            self.state,
            SlotState::Warm | SlotState::Lazy | SlotState::Parked | SlotState::Waking
        )
    }
    fn paused(&self) -> bool {
        self.state == SlotState::Parked || (self.state == SlotState::Warm && !self.allowed)
    }
    fn failed(&mut self, exhausted: bool) {
        self.offer = None;
        self.state = if exhausted {
            SlotState::Failed
        } else if *self.stop.borrow() {
            SlotState::Parked
        } else {
            SlotState::Starting
        };
    }
    fn available(&self) -> bool {
        self.allowed && self.state == SlotState::Warm && self.offered()
    }
    fn busy(&self) -> bool {
        self.state == SlotState::Warm && self.offer.is_none()
    }
    fn offered(&self) -> bool {
        self.offer.as_ref().is_some_and(|o| !o.is_closed())
    }
}

struct ProcessControl {
    stop: watch::Receiver<bool>,
    shutdown: watch::Receiver<bool>,
}

impl ProcessControl {
    async fn wait_for_start(&mut self, delay: Duration) -> bool {
        // Only a worker shutdown may cancel supervision. Check the latest
        // park request after backoff, even if it changed while waiting.
        if !delay.is_zero() {
            tokio::select! {
                biased;
                _ = self.shutdown.changed() => return false,
                _ = sleep(delay) => {},
            }
        }
        while *self.stop.borrow_and_update() {
            tokio::select! {
                _ = self.shutdown.changed() => return false,
                change = self.stop.changed() => if change.is_err() { return false; },
            }
        }
        !*self.shutdown.borrow()
    }
}

struct Process {
    db: Arc<dyn Journal>,
    log_sink: Option<Arc<dyn LogSink>>,
    index: usize,
    pool: String,
    pools: Vec<String>,
    slots: usize,
    slot_indices: Vec<usize>,
    events: mpsc::Sender<Event>,
    control: ProcessControl,
}
impl Process {
    async fn supervise(mut self, init: Arc<Session>, lazy: bool) -> Result<()> {
        if lazy {
            let queue = env::var("QUEUECUMBER_QUEUE").unwrap_or_else(|_| "default".into());
            let build = env::var("QUEUECUMBER_BUILD").unwrap_or_else(|_| "001".into());
            'demand: loop {
                for pool_name in &self.pools {
                    let demand = self.db.demand(&queue, pool_name, &build);
                    tokio::select! {
                        _=self.control.shutdown.changed()=>return Ok(()),
                        result=timeout(Duration::from_secs(3),demand)=>match result{
                            Ok(Ok(true))=>break 'demand,
                            Ok(Ok(false))=>{},
                            _=>{},
                        }
                    }
                }
                sleep(Duration::from_millis(500)).await;
                if *self.control.shutdown.borrow() {
                    return Ok(());
                }
            }
        }

        let mut failures = VecDeque::new();
        let mut delay = Duration::ZERO;
        while self.control.wait_for_start(delay).await {
            if !delay.is_zero() {
                self.events
                    .send(Event::Restart)
                    .await
                    .map_err(Error::other)?;
                delay = Duration::ZERO;
            }
            let result = timeout(
                Duration::from_secs(10),
                Executor::start(&self.pool, self.slots, &init, self.log_sink.clone(), false),
            )
            .await;
            let error = match result {
                Ok(Ok(mut ex)) => {
                    let first = self.slot_indices[0];
                    self.events
                        .send(Event::Pid(first, Some(ex.pid())))
                        .await
                        .map_err(Error::other)?;
                    let served = ex
                        .serve(
                            self.db.clone(),
                            &self.slot_indices,
                            &self.events,
                            &mut self.control.stop,
                        )
                        .await;
                    self.events
                        .send(Event::Pid(first, None))
                        .await
                        .map_err(Error::other)?;
                    match served {
                        Ok(()) => continue,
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
            let now = Instant::now();
            failures.push_back(now);
            while failures
                .front()
                .is_some_and(|t| now.duration_since(*t) > Duration::from_secs(60))
            {
                failures.pop_front();
            }
            let exhausted = failures.len() >= 4;
            self.events
                .send(Event::Failed {
                    first: self.slot_indices[0],
                    exhausted,
                })
                .await
                .map_err(Error::other)?;
            if *self.control.shutdown.borrow() {
                return Err(error);
            }
            if exhausted {
                eprintln!("restart limit pool={} index={}", self.pool, self.index);
                return Ok(());
            }
            let ms = (100u64 << failures.len()) + rand::random_range(0..100);
            eprintln!("backoff pool={} ms={ms}", self.pool);
            delay = Duration::from_millis(ms);
        }
        Ok(())
    }
}

struct Scheduler {
    admission: admission::Controller,
    slots: Vec<Slot>,
    session: String,
    build: String,
    registered: bool,
    stopping: bool,
}
impl Scheduler {
    async fn scan(&mut self, db: &dyn Journal) -> Result<Duration> {
        self.admission.apply(&mut self.slots);
        let mut slots = BTreeMap::new();
        for slot in self
            .slots
            .iter()
            .filter(|s| s.state == SlotState::Warm && s.allowed)
        {
            *slots.entry(slot.pool.clone()).or_insert(0usize) += 1;
        }
        let worker = WorkerInfo {
            queue: env::var("QUEUECUMBER_QUEUE").unwrap_or_else(|_| "default".into()),
            node: env::var("NODE").unwrap_or_default(),
            session: self.session.clone(),
            build: self.build.clone(),
            active: env::var_os("STANDBY").is_none(),
            slots,
            ready: self.slots.iter().all(Slot::ready) && !self.stopping,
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
                        slot.state = SlotState::Starting;
                        if pool != "workflow" {
                            unsent.push(job.request);
                        }
                    }
                }
                if count > 0 && self.admission.tracks(pool) {
                    let full = !self.slots.iter().any(|s| s.pool == *pool && s.available());
                    self.admission.claimed(pool, full);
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

pub async fn plan(db: Arc<dyn Journal>, json: bool) -> Result<()> {
    let init = timeout(Duration::from_secs(10), db.init())
        .await
        .map_err(|_| Error::other("catalog lookup timed out"))??;
    let mut plan = sizing::Plan::from_env(&init)?;
    plan.plan_sources(false).await?;
    plan.print(json);
    Ok(())
}

pub async fn worker(db: Arc<dyn Journal>, only: bool) -> Result<()> {
    let store_logs = match resources::setting("QUEUECUMBER_LOG_STORAGE_ENABLED")?.as_deref() {
        None | Some("1") => true,
        Some("0") => false,
        Some(v) if v.eq_ignore_ascii_case("true") => true,
        Some(v) if v.eq_ignore_ascii_case("false") => false,
        _ => {
            return Err(Error::other(
                "QUEUECUMBER_LOG_STORAGE_ENABLED must be true, false, 1 or 0",
            ));
        }
    };
    db.lease_policy().validate()?;
    let (health, snapshot) = health::start(db.clone()).await?;
    let warn = duration("QUEUECUMBER_DRAIN_WARN_MS", 300000)?;
    let budget = duration("QUEUECUMBER_TERMINATION_MS", 50000)?;
    let mut shutdown = signal(SignalKind::terminate())?;
    let connecting = Instant::now();
    let init = loop {
        tokio::select! {
        _=shutdown.recv()=>return Ok(()),
        result=timeout(Duration::from_secs(3),db.init())=>match result {
        Ok(Ok(init))=>break Arc::new(init),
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

    let mut plan = if only {
        sizing::Plan::dedicated()?
    } else {
        sizing::Plan::from_env(&init)?
    };
    let mut sources = crate::subscriptions::supervisor::prepare(
        db.as_ref(),
        &init.session,
        plan.plan_sources(only).await?,
    )
    .await?;
    if !plan.automatic.is_empty() {
        eprintln!("worker plan {}", plan.report());
    }

    let mut scheduler = Scheduler {
        admission: admission::Controller::new(&plan),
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
    for (index, spec) in plan.specs.into_iter().enumerate() {
        let mut slot_indices = Vec::with_capacity(spec.slots);
        let (pause, paused) = watch::channel(false);
        for (pool_name, count) in &spec.pool_slots {
            for _ in 0..*count {
                slot_indices.push(scheduler.slots.len());
                scheduler.slots.push(Slot {
                    pool: pool_name.clone(),
                    offer: None,
                    state: if spec.lazy {
                        SlotState::Lazy
                    } else {
                        SlotState::Starting
                    },
                    width: spec.slots,
                    allowed: true,
                    stop: pause.clone(),
                    pid: None,
                });
            }
        }
        let process = Process {
            db: db.clone(),
            log_sink: if store_logs { Some(db.clone()) } else { None },
            index,
            pool: spec.pool,
            pools: spec.pools,
            slots: spec.slots,
            slot_indices,
            events: tx.clone(),
            control: ProcessControl {
                shutdown: stop.subscribe(),
                stop: paused,
            },
        };
        tasks.spawn(process.supervise(init.clone(), spec.lazy));
    }
    let (source_ready, ready_rx) = watch::channel(false);
    let mut draining = None;
    let mut warned = false;
    let mut terminated = None;
    loop {
        if !scheduler.stopping && scheduler.admission.due() {
            let pids = scheduler.slots.iter().filter_map(|s| s.pid).collect();
            let sender = tx.clone();
            tokio::task::spawn_blocking(move || {
                let _ = sender.blocking_send(Event::Sample(resources::Sample::read(pids)));
            });
        }
        let started = Instant::now();
        let scan = scheduler.scan(db.as_ref());
        let remaining = terminated.map_or(Duration::MAX, |t: Instant| {
            budget.saturating_sub(t.elapsed())
        });
        if remaining.is_zero() {
            return Err(Error::other("termination budget exhausted"));
        }
        let scan = tokio::select! {
            biased;
            _=shutdown.recv(),if terminated.is_none()=>{
                scheduler.stopping=true;
                terminated=Some(Instant::now());
                stop.send_replace(true);
                health.send_modify(|h|h.ready=false);
                continue;
            }
            result=timeout(Duration::from_secs(3).min(remaining), scan)=>result,
        };
        let mut connection_ok = matches!(scan, Ok(Ok(_)));
        let delay = match scan {
            Ok(Ok(d)) => d,
            _ => {
                eprintln!("database unavailable session={}", scheduler.session);
                Duration::from_millis(500)
            }
        };
        if connection_ok && scheduler.registered && !scheduler.stopping {
            if let Some(runtime) = sources.take() {
                runtime.register().await?;
                tasks.spawn(runtime.run(stop.subscribe(), ready_rx.clone()));
            }
            let ready = scheduler.slots.iter().all(Slot::ready);
            source_ready.send_if_modified(|r| {
                if *r != ready {
                    *r = ready;
                    true
                } else {
                    false
                }
            });
        }
        let healthy_scan = connection_ok && started.elapsed() < Duration::from_millis(100);
        if scheduler.stopping {
            let start = draining.get_or_insert_with(|| {
                println!("DRAINING {}", scheduler.session);
                stop.send_replace(true);
                for slot in &scheduler.slots {
                    slot.stop.send_replace(true);
                }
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
            h.ready =
                connection_ok && !scheduler.stopping && scheduler.slots.iter().all(Slot::ready);
            if h.ready && !h.started {
                println!("ready {}", scheduler.session);
            }
            h.started |= h.ready;
            h.available = scheduler.slots.iter().filter(|s| s.available()).count();
            h.paused = scheduler.slots.iter().filter(|s| s.paused()).count();
            h.busy = scheduler.slots.iter().filter(|s| s.busy()).count();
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
                stop.send_replace(true);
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
                            scheduler.slots[i].state = SlotState::Warm;
                        }
                        Event::Failed { first, exhausted } => {
                            let end = first + scheduler.slots[first].width;
                            for slot in &mut scheduler.slots[first..end] {
                                slot.failed(exhausted);
                            }
                        }
                        Event::Sample(sample)=>{
                            if !scheduler.stopping{
                                scheduler.admission.observe(sample,&mut scheduler.slots,healthy_scan);
                            }
                        }
                        Event::Pid(i,pid)=>scheduler.slots[i].pid=pid,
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
    #[tokio::test]
    async fn reactivation_during_backoff_does_not_end_supervision() {
        let (park, stop) = watch::channel(true);
        let (end, shutdown) = watch::channel(false);
        let mut control = ProcessControl { stop, shutdown };
        let start = control.wait_for_start(Duration::from_millis(5));
        let wake = async {
            park.send_replace(false);
        };
        let (active, ()) = tokio::join!(biased; start, wake);
        assert!(active);
        park.send_replace(true);
        end.send_replace(true);
        assert!(!control.wait_for_start(Duration::from_secs(30)).await);
    }
}
