use crate::{
    executor::Executor,
    health,
    postgres::{Db, listen},
    wire::check,
};
use serde_json::{Value, json};
use std::{
    collections::{BTreeMap, VecDeque},
    env,
    io::{Error, Result},
    time::{Duration, Instant},
};
use tokio::{
    process::Command,
    signal::unix::{SignalKind, signal},
    sync::{mpsc, oneshot, watch},
    task::JoinSet,
    time::{sleep, timeout},
};

pub async fn migrate() -> Result<()> {
    check(
        Command::new("python")
            .args(["-m", "queuecumber.storage", "migrate"])
            .kill_on_drop(true)
            .status()
            .await?
            .success(),
    )
}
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

fn pools(init: &Value) -> Result<Vec<(String, bool)>> {
    let mut counts: BTreeMap<String, usize> = if let Ok(raw) = env::var("QUEUECUMBER_POOLS") {
        serde_json::from_str(&raw).map_err(|_| Error::other("QUEUECUMBER_POOLS"))?
    } else {
        BTreeMap::new()
    };
    let defs = init["catalog"]
        .as_object()
        .ok_or(Error::other("missing catalog"))?;
    for def in defs.values() {
        let pool = def["pool"].as_str().ok_or(Error::other("missing pool"))?;
        counts.entry(pool.into()).or_insert(1);
    }
    let mut names = vec![];
    for (pool, n) in counts {
        if n > 16 || !defs.values().any(|d| d["pool"] == pool) {
            return Err(Error::other("invalid pool capacity"));
        }
        names.extend(std::iter::repeat_n((pool, n == 0), n.max(1)));
    }
    if names.len() > 32 {
        return Err(Error::other("slot limit"));
    }
    Ok(names)
}

// Stop locally if DB confirmation cannot arrive within the last known lease.
// The database still decides which completion can be committed.
const LEASE: Duration = Duration::from_secs(30);
struct Job {
    request: Value,
    claimed: Instant,
}
async fn renew(owner: &Value, mut confirmed: Instant) -> Result<()> {
    loop {
        let remaining = LEASE.saturating_sub(confirmed.elapsed());
        sleep(Duration::from_secs(5).min(remaining)).await;
        let remaining = LEASE.saturating_sub(confirmed.elapsed());
        if remaining.is_zero() {
            return Err(Error::other("lease confirmation expired"));
        }
        let sent = Instant::now();
        let result = timeout(Duration::from_secs(3).min(remaining), async {
            Db::new().await?.call("renew", owner).await
        })
        .await;
        match result {
            Ok(Ok(Value::Bool(true))) => {
                confirmed = sent;
                println!("renew {}", owner["token"]["attempt_id"]);
            }
            Ok(Ok(_)) => return Err(Error::other("lease lost")),
            _ => eprintln!("renew unavailable {}", owner["token"]["attempt_id"]),
        }
    }
}
async fn execute(ex: &mut Executor, job: Job) -> Result<()> {
    let Job {
        request: j,
        claimed,
    } = job;
    let budget = Duration::from_millis(j["budget_ms"].as_u64().unwrap_or(120000));
    if claimed.elapsed() >= LEASE.min(budget) {
        return Err(Error::other("expired dispatch"));
    }
    let token = &j["token"];
    let owner = json!({"session":j["session"],"token":token});
    if token["step_id"] == "s1" && fault("before-send") {
        std::fs::remove_file("/tmp/before-send")?;
        let msg =
            json!({"session":j["session"],"token":token,"base":j["base"],"out":{"not_sent":true}});
        check(Db::new().await?.call("finish", &msg).await?["status"] == "COMMITTED")?;
        println!("not sent {token}");
        return Ok(());
    }
    let out = tokio::select! {
        result = ex.run(&j) => result?,
        _ = sleep(budget.saturating_sub(claimed.elapsed())) => return Err(Error::other("attempt timeout")),
        lost = renew(&owner, claimed) => return lost,
    };
    let msg = json!({"session":j["session"],"token":token,"base":j["base"],"out":out});
    let mut answer = loop {
        match timeout(Duration::from_secs(4), async {
            Db::new().await?.call("finish", &msg).await
        })
        .await
        {
            Ok(Ok(answer)) => break answer,
            _ => sleep(Duration::from_millis(500)).await,
        }
    };
    if token["step_id"] == "s1" && fault("lose-commit") {
        answer = Db::new().await?.call("finish", &msg).await?;
        check(answer["status"] == "DUPLICATE")?;
    }
    println!("ack {} {}", token, answer);
    ex.ack(&j, &answer).await
}

enum Event {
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
struct Process {
    index: usize,
    pool: String,
    events: mpsc::Sender<Event>,
    stop: watch::Receiver<bool>,
}
impl Process {
    async fn serve(&mut self, ex: &mut Executor) -> Result<()> {
        loop {
            // An offer belongs to this exact child, never to its replacement.
            let (offer, job) = oneshot::channel();
            self.events
                .send(Event::Available(self.index, offer))
                .await
                .map_err(Error::other)?;
            let job = tokio::select! {
                biased;
                job = job => job.map_err(Error::other)?,
                _ = self.stop.changed() => return timeout(Duration::from_secs(10), ex.stop()).await?,
                _ = ex.exited() => return Err(Error::other("executor EOF"))
            };
            let attempt = job.request["token"]["attempt_id"].clone();
            if let Err(e) = execute(ex, job).await {
                eprintln!(
                    "executor failed pool={} pid={} attempt={attempt} error={e}",
                    self.pool,
                    ex.pid()
                );
                return Err(e);
            }
        }
    }
    async fn supervise(mut self, init: Value, lazy: bool) -> Result<()> {
        if lazy {
            let queue = env::var("QUEUECUMBER_QUEUE").unwrap_or_else(|_| "default".into());
            let build = env::var("QUEUECUMBER_BUILD").unwrap_or_else(|_| "001".into());
            let mut connection = None;
            loop {
                let demand = async {
                    if connection.is_none() {
                        connection = Some(Db::new().await?);
                    }
                    connection
                        .as_ref()
                        .unwrap()
                        .demand(&queue, &self.pool, &build)
                        .await
                };
                tokio::select! {
                    _=self.stop.changed()=>return Ok(()),
                    result=timeout(Duration::from_secs(3),demand)=>match result{
                        Ok(Ok(true))=>break,
                        Ok(Ok(false))=>{},
                        _=>connection=None,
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
            let result = timeout(Duration::from_secs(10), Executor::start(&self.pool, &init)).await;
            let error = match result {
                Ok(Ok(mut ex)) => match self.serve(&mut ex).await {
                    Ok(()) => return Ok(()),
                    Err(e) => {
                        ex.kill().await;
                        e
                    }
                },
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
            self.events
                .send(Event::Failed(self.index))
                .await
                .map_err(Error::other)?;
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
    session: Value,
    build: String,
    registered: bool,
    stopping: bool,
}
impl Scheduler {
    async fn scan(&mut self, db: &mut Db) -> Result<Duration> {
        let mut slots = BTreeMap::new();
        for slot in self.slots.iter().filter(|s| s.warm) {
            *slots.entry(&slot.pool).or_insert(0usize) += 1;
        }
        let request = json!({
            "queue":env::var("QUEUECUMBER_QUEUE").unwrap_or_else(|_|"default".into()),
            "node": env::var("NODE").unwrap_or_default(),
            "session": self.session,
            "build": self.build,
            "active": env::var_os("STANDBY").is_none(),
            "slots": slots,
            "ready": self.slots.iter().all(|s| s.warm || s.lazy) && !self.stopping
        });
        let status = db
            .control(if self.registered { "pulse" } else { "register" }, &request)
            .await?;
        self.registered = true;
        if self.stopping && status["mode"] == "SERVING" {
            db.control(
                "drain",
                &json!({"session":self.session,"generation":status["generation"]}),
            )
            .await?;
        }
        self.stopping |= status["mode"] != "SERVING";
        db.call("tick", &Value::Null).await?;
        if self.stopping {
            return Ok(Duration::from_secs(1));
        }
        let mut free = vec![];
        if status["admit"] == true {
            for slot in self
                .slots
                .iter_mut()
                .filter(|s| s.offer.as_ref().is_some_and(|o| !o.is_closed()))
            {
                let claimed = Instant::now();
                let j = db
                    .call("claim", &json!({"session":self.session,"pool":slot.pool}))
                    .await?;
                if j.is_null() {
                    free.push(slot.pool.clone());
                    continue;
                }
                println!("dispatch {} {}", self.session, j["token"]);
                let offer = slot.offer.take().expect("checked free slot");
                if let Err(job) = offer.send(Job {
                    request: j,
                    claimed,
                }) {
                    slot.warm = false;
                    let j = job.request;
                    if slot.pool != "workflow" {
                        let msg = json!({"session":j["session"],"token":j["token"],"base":j["base"],"out":{"not_sent":true}});
                        db.call("finish", &msg).await?;
                    }
                }
            }
        }
        let ms = db
            .call("delay", &json!({"session":self.session,"free":free}))
            .await?
            .as_u64()
            .unwrap_or(1000);
        Ok(Duration::from_millis(ms.min(1000)))
    }
}

pub async fn worker() -> Result<()> {
    let health = health::start().await?;
    let warn = duration("QUEUECUMBER_DRAIN_WARN_MS", 300000)?;
    let budget = duration("QUEUECUMBER_TERMINATION_MS", 50000)?;
    let mut shutdown = signal(SignalKind::terminate())?;
    let connecting = Instant::now();
    let mut db = loop {
        tokio::select! {
        _=shutdown.recv()=>return Ok(()),
        result=timeout(Duration::from_secs(3),Db::new())=>if let Ok(Ok(db))=result{break db}
        }
        health.send_modify(|h| h.updated = Instant::now());
        sleep(Duration::from_millis(500)).await;
    };
    eprintln!(
        "worker db_connected elapsed_us={}",
        connecting.elapsed().as_micros()
    );
    let init = db.init().await?;
    let mut scheduler = Scheduler {
        slots: vec![],
        session: init["session"].clone(),
        build: env::var("QUEUECUMBER_BUILD").unwrap_or_else(|_| "001".into()),
        registered: false,
        stopping: false,
    };
    let (wake, mut notifications) = watch::channel(false);
    let mut listener = tokio::spawn(listen(wake));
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
    for (index, (pool, lazy)) in pools(&init)?.into_iter().enumerate() {
        let process = Process {
            index,
            pool: pool.clone(),
            events: tx.clone(),
            stop: stop.subscribe(),
        };
        tasks.spawn(process.supervise(init.clone(), lazy));
        scheduler.slots.push(Slot {
            pool,
            offer: None,
            warm: false,
            lazy,
        });
    }
    let mut draining = None;
    let mut warned = false;
    let mut terminated = None;
    let mut connection_ok = true;
    loop {
        let scan = async {
            if !connection_ok {
                db = Db::new().await?;
            }
            scheduler.scan(&mut db).await
        };
        let remaining = terminated.map_or(Duration::MAX, |t: Instant| {
            budget.saturating_sub(t.elapsed())
        });
        if remaining.is_zero() {
            return Err(Error::other("termination budget exhausted"));
        }
        let scan = timeout(Duration::from_secs(3).min(remaining), scan).await;
        connection_ok = matches!(scan, Ok(Ok(_)));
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
                let request = json!({"session":scheduler.session});
                if matches!(
                    timeout(
                        Duration::from_secs(1).min(remaining),
                        db.control("drained", &request)
                    )
                    .await,
                    Ok(Ok(Value::Bool(true)))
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
            Some(event) = rx.recv() => match event {
                Event::Available(i,offer) => {
                    scheduler.slots[i].offer = Some(offer);
                    scheduler.slots[i].warm = true;
                    scheduler.slots[i].lazy = false;
                },
                Event::Failed(i) => {
                    scheduler.slots[i].offer = None;
                    scheduler.slots[i].warm = false;
                },
                Event::Restart => health.send_modify(|h| h.restarts += 1)
            },
            _ = notifications.changed() => {},
            _ = sleep(delay.min(remaining)) => {}
        }
    }
}
