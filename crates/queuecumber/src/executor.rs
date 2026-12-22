mod permits;
use crate::replay::Recorded;
use crate::runtime::{Event, Job, fault, renew_lease};
use crate::wire::*;
use futures_util::{StreamExt, future::BoxFuture, stream::FuturesUnordered};
use queuecumber_core::{
    Journal, LogBatch, LogSink,
    journal::{Ack, Claim, FinishStatus, LeasePolicy, Session},
};
use serde_json::{Value, json};
use sha2::{Digest, Sha256};
use std::{
    collections::{HashMap, VecDeque},
    io::{Error, Result},
    os::{fd::OwnedFd, unix::net::UnixStream as Pair},
    process::Stdio,
    sync::Arc,
    time::Instant,
};
use tokio::{
    io::{AsyncReadExt, AsyncWriteExt},
    net::UnixStream,
    process::{Child, Command},
    sync::{mpsc, oneshot, watch},
    task::JoinSet,
    time::{Duration, sleep, sleep_until, timeout},
};

fn required<T>(x: Option<T>) -> Result<T> {
    x.ok_or_else(|| Error::other("missing executor field"))
}
fn string(v: &Value) -> Result<String> {
    Ok(required(v.as_str())?.into())
}
fn payload(value: &Value, schema: &Value) -> Result<Payload> {
    Ok(Payload {
        codec: Some("json".into()),
        schema_id: Some(string(schema)?),
        inline_data: Some(serde_json::to_vec(value)?),
        blob: None,
    })
}
fn unpack(p: Payload, schema: &Value) -> Result<Value> {
    check(p.codec.as_deref() == Some("json") && p.schema_id.as_deref() == schema.as_str())?;
    Ok(serde_json::from_slice(&required(p.inline_data)?)?)
}
struct Incoming {
    env: Envelope,
    completion: Option<[u8; 32]>,
}
async fn read_frame(reader: &mut (impl tokio::io::AsyncRead + Unpin)) -> Result<Incoming> {
    let n = reader.read_u32().await? as usize;
    check((1..=MAX).contains(&n))?;
    let mut b = vec![0; n];
    reader.read_exact(&mut b).await?;
    let env = Envelope::parse(&b)?;
    env.validate()?;
    // Include the token and the complete wire outcome before journal decoding
    // normalizes it. Never retain the (potentially 8 MiB) result for retries.
    let completion = (env.activity_completion.is_some() || env.workflow_completion.is_some())
        .then(|| Sha256::digest(&b).into());
    Ok(Incoming { env, completion })
}
async fn receive(reader: &mut (impl tokio::io::AsyncRead + Unpin)) -> Result<Envelope> {
    Ok(read_frame(reader).await?.env)
}

impl From<&queuecumber_core::journal::Token> for Token {
    fn from(t: &queuecumber_core::journal::Token) -> Self {
        Self {
            namespace: Some(t.namespace.clone()),
            tenant_id: Some(t.tenant_id.clone()),
            run_id: Some(t.run_id.clone()),
            command_id: Some(t.command_id.clone()),
            attempt_id: Some(t.attempt_id.clone()),
            epoch: Some(t.epoch),
            step_id: Some(t.step_id.clone()),
        }
    }
}
const HEARTBEAT_WATCHDOG: Duration = Duration::from_secs(2);
const LEASE_TIMEOUT_GRACE: Duration = Duration::from_secs(2);

pub struct Executor {
    child: Child,
    socket: Option<UnixStream>,
    init: Arc<Session>,
    id: String,
    pools: Vec<String>,
    slots: usize,
}
/// Keep only the dispatch metadata needed for cancellation and commit.
struct PendingJob {
    owner: queuecumber_core::journal::Owner,
    base: u64,
    handler: String,
    deadline: Option<i64>,
}

impl From<Claim> for PendingJob {
    fn from(job: Claim) -> Self {
        Self {
            owner: job.owner,
            base: job.base,
            handler: job.handler,
            deadline: job.deadline,
        }
    }
}

struct InFlight {
    slot_idx: usize,
    job: PendingJob,
    token: Token,
    recorded: Option<Recorded>,
    cancelled: bool,
    checking_cancel: bool,
    check_cancel: tokio::time::Instant,
    grace_started: bool,
    _done: watch::Sender<bool>,
}
enum TaskEvent {
    LeaseLost(String, Error),
    Timeout(String),
    GraceExpired(String, Error),
    CancelCheck(String, bool),
    Finished { corr: String, answer: Ack },
}
fn ack_status(answer: &Ack) -> u32 {
    match answer.status {
        FinishStatus::Committed => 1,
        FinishStatus::Duplicate => 2,
        FinishStatus::Stale => 3,
        FinishStatus::Conflict => 4,
        FinishStatus::RevisionConflict => 5,
    }
}
fn spawn_with_cancel<F>(
    tasks: &mut JoinSet<TaskEvent>,
    mut stop: watch::Receiver<bool>,
    fut: F,
    map: impl FnOnce(F::Output) -> TaskEvent + Send + 'static,
) where
    F: std::future::Future + Send + 'static,
    F::Output: Send + 'static,
{
    tasks.spawn(async move {
        tokio::select! {
            biased;
            _ = stop.changed() => TaskEvent::CancelCheck(String::new(), false),
            out = fut => map(out),
        }
    });
}
impl Executor {
    pub async fn start(
        pool: &str,
        slots: usize,
        init: &Arc<Session>,
        db: Option<Arc<dyn LogSink>>,
        probe: bool,
    ) -> Result<Self> {
        let pools: Vec<String> = pool
            .split(',')
            .filter(|s| !s.is_empty())
            .map(str::to_string)
            .collect();
        check(!pools.is_empty() && slots >= 1)?;
        if pools.len() > 1 {
            check(!pools.iter().any(|p| p == "isolated"))?;
        } else if pools[0] == "isolated" {
            check(slots == 1)?;
        }
        let (parent, child) = Pair::pair()?;
        parent.set_nonblocking(true)?;
        let session = init.session.clone();
        let id = format!(
            "{:08x}-{:04x}-4{:03x}-8{:03x}-{:012x}",
            rand::random::<u32>(),
            rand::random::<u16>(),
            rand::random::<u16>() & 4095,
            rand::random::<u16>() & 4095,
            rand::random::<u64>() & 0xffffffffffff
        );
        let build = std::env::var("QUEUECUMBER_BUILD").unwrap_or_else(|_| "001".into());
        let mut command = Command::new("python");
        command
            .env_remove("QUEUECUMBER_API_KEYS")
            .env_remove("QUEUECUMBER_API_KEY")
            .env_remove("QUEUECUMBER_SESSION_SECRET");
        #[cfg(target_os = "linux")]
        {
            let parent_pid = std::process::id();
            // SAFETY: only async-signal-safe syscalls between fork and exec.
            unsafe {
                command.pre_exec(move || {
                    if libc::prctl(libc::PR_SET_PDEATHSIG, libc::SIGKILL) != 0
                        || libc::getppid() as u32 != parent_pid
                    {
                        return Err(Error::from_raw_os_error(libc::ECHILD));
                    }
                    let _ = libc::prctl(libc::PR_SET_THP_DISABLE, 1, 0, 0, 0);
                    Ok(())
                });
            }
        }
        let descriptors = crate::telemetry::attach(&mut command, db, !probe)?;
        let spawning = std::time::Instant::now();
        let slot_arg = slots.to_string();
        let process = command
            .args([
                "-m",
                "queuecumber._runtime.executor",
                pool,
                &session,
                &id,
                &slot_arg,
            ])
            .stdin(Stdio::from(OwnedFd::from(child)))
            .stdout(if probe {
                Stdio::null()
            } else {
                Stdio::inherit()
            })
            .kill_on_drop(true)
            .spawn()?;
        // Command retains the child socket. Release it before waiting for Ready or EOF.
        drop(command);
        drop(descriptors);
        let mut ex = Self {
            child: process,
            socket: Some(UnixStream::from_std(parent)?),
            id,
            init: Arc::clone(init),
            pools,
            slots,
        };
        let hello = ex.read().await?;
        let corr = required(hello.correlation_id)?;
        let reg = required(hello.register_executor)?;
        check(
            reg.pool.as_deref() == Some(pool)
                && reg.build_id.as_deref() == Some(build.as_str())
                && reg.slots == Some(slots as u32)
                && reg.capabilities.is_empty(),
        )?;
        let mut expected: std::collections::HashSet<_> = required(ex.init.catalog.as_object())?
            .iter()
            .filter(|(_, d)| ex.pools.iter().any(|p| d["pool"] == p.as_str()))
            .map(|(k, _)| k.clone())
            .collect();
        check(!expected.is_empty())?;
        for h in reg.handlers {
            let name = required(h.name)?;
            let def = &ex.init.catalog[&name];
            let kind = match def["kind"].as_str() {
                Some("workflow") => 1,
                Some("activity") => 2,
                Some("reconcile") => 3,
                _ => 0,
            };
            check(
                expected.remove(&name)
                    && h.kind == Some(kind)
                    && h.input_schema_id.as_deref() == def["input"].as_str()
                    && h.output_schema_id.as_deref() == def["output"].as_str()
                    && h.registration_id.as_deref() == def["registration"].as_str(),
            )?;
        }
        check(expected.is_empty())?;
        let mut reply = ex.envelope(&corr);
        reply.registered = Some(Registered {
            max_frame_bytes: Some(MAX as u32),
            heartbeat_interval_ms: Some(250),
            ..Default::default()
        });
        ex.send(reply).await?;
        let ready = ex.read().await?;
        check(
            ready.correlation_id == Some(corr)
                && required(ready.ready)?.slots == Some(slots as u32),
        )?;
        eprintln!(
            "executor ready pool={pool} id={} slots={slots} pid={} startup_us={}",
            ex.id,
            ex.pid(),
            spawning.elapsed().as_micros()
        );
        Ok(ex)
    }
    pub fn pid(&self) -> u32 {
        self.child.id().unwrap_or_default()
    }
    pub async fn kill(&mut self) {
        let _ = self.child.kill().await;
        let _ = self.child.wait().await;
    }
    fn envelope(&self, corr: &str) -> Envelope {
        Envelope {
            protocol_major: Some(MAJOR),
            worker_session_id: Some(self.init.session.clone()),
            executor_id: Some(self.id.clone()),
            correlation_id: Some(corr.into()),
            ..Default::default()
        }
    }
    fn socket_mut(&mut self) -> Result<&mut UnixStream> {
        self.socket
            .as_mut()
            .ok_or_else(|| Error::other("executor socket closed"))
    }
    async fn send(&mut self, env: Envelope) -> Result<()> {
        self.socket_mut()?.write_all(&env.frame()?).await
    }
    async fn read(&mut self) -> Result<Envelope> {
        let session = self.init.session.clone();
        let id = self.id.clone();
        let env = receive(self.socket_mut()?).await?;
        check(
            env.executor_id.as_ref() == Some(&id)
                && env.worker_session_id.as_ref() == Some(&session),
        )?;
        Ok(env)
    }
    fn task_envelope(&self, j: &Claim) -> Result<(String, Token, Option<Recorded>, Envelope)> {
        let token = Token::from(&j.owner.token);
        let name = j.handler.clone();
        let def = &self.init.catalog[&name];
        let pool_name = required(def["pool"].as_str())?;
        check(self.pools.iter().any(|p| p == pool_name))?;
        let corr = required(token.attempt_id.clone())?;
        let task = Task {
            token: Some(token.clone()),
            handler: Some(name),
            input: Some(payload(&j.input, &def["input"])?),
            registration_id: Some(string(&def["registration"])?),
            deadline_unix_ms: j.deadline,
            traceparent: j
                .previous
                .as_deref()
                .and_then(|id| Some(format!("00-{id}-{}-01", id.get(16..32)?))),
        };
        let mut env = self.envelope(&corr);
        let recorded = if pool_name == "workflow" {
            let projection = crate::replay::project(
                j.base,
                required(j.history.as_deref())?,
                &self.init.catalog,
            )?;
            env.workflow_activation = Some(WorkflowActivation {
                task: Some(task),
                base_revision: Some(j.base),
                replay_json: Some(projection.json),
                more_pages: None,
            });
            Some(projection.recorded)
        } else {
            env.activity_task = Some(ActivityTask {
                task: Some(task),
                effect_id: Some(required(j.effect.clone())?),
                attempt_number: Some(required(j.number)?),
                heartbeat_timeout_ms: def["heartbeat_ms"].as_u64(),
                reconcile: Some(j.reconcile),
                cancel_policy: Some("WAIT".into()),
            });
            None
        };
        Ok((corr, token, recorded, env))
    }
    fn decode_completion(
        &self,
        handler: &str,
        base: u64,
        token: &Token,
        recorded: Option<&Recorded>,
        result: Envelope,
    ) -> Result<Value> {
        let def = &self.init.catalog[handler];
        let mut deferred = vec![];
        let (mut returned, success, failure, other) = if let Some(recorded) = recorded {
            let c = required(result.workflow_completion)?;
            check(c.base_revision == Some(base))?;
            check(c.non_deterministic.is_none() || c.commands_json.is_none())?;
            let (batch, next) = crate::replay::decisions(
                c.commands_json.as_deref(),
                c.waiting.is_some(),
                recorded,
                &self.init.catalog,
                def,
            )?;
            deferred = batch;
            let other = if let Some(cmd) = next {
                Value::from_iter([("command".to_owned(), cmd)])
            } else if let Some(diff) = c.non_deterministic {
                json!({"divergence":diff})
            } else {
                Value::Null
            };
            (required(c.token)?, c.success, c.failure, other)
        } else {
            let c = required(result.activity_completion)?;
            let other = if c.unknown.is_some() {
                json!({"unknown":"UNKNOWN"})
            } else {
                Value::Null
            };
            (required(c.token)?, c.success, c.failure, other)
        };
        returned.step_id.get_or_insert_default();
        check(&returned == token)?;
        let mut out = if let Some(p) = success {
            Value::from_iter([("success".to_owned(), unpack(p, &def["output"])?)])
        } else if let Some(f) = failure {
            json!({"failure":required(f.code)?,"retryable":f.retryable.unwrap_or_default()})
        } else {
            check(!other.is_null())?;
            other
        };
        if !deferred.is_empty() {
            out["deferred"] = Value::Array(deferred);
        }
        Ok(out)
    }
    pub async fn run(&mut self, j: &Claim, db: Option<&dyn Journal>) -> Result<Value> {
        let (corr, token, recorded, env) = self.task_envelope(j)?;
        let wf = recorded.is_some();
        self.send(env).await?;
        let mut sequence = 0;
        let mut check_cancel = tokio::time::Instant::now();
        let mut cancelled = false;
        let mut pending = permits::Pending::default();
        let result = loop {
            let header = self.envelope(&corr);
            let reply = pending.read(self.socket_mut()?, header, &token).await?;
            if let Some(req) = reply.permit_request {
                check(!wf && req.token.as_ref() == Some(&token))?;
                pending.request(
                    required(db)?,
                    &j.owner,
                    required(reply.correlation_id)?,
                    req,
                    cancelled,
                )?;
                continue;
            }
            if let Some(cancel) = reply.permit_cancel {
                check(!wf && cancel == token)?;
                pending.cancel(&required(reply.correlation_id)?);
                continue;
            }
            check(reply.correlation_id.as_ref() == Some(&corr))?;
            if let Some(h) = reply.heartbeat {
                check(
                    h.sequence.unwrap_or_default() > sequence
                        && h.active.len() == 1
                        && h.active[0].attempt_id == token.attempt_id,
                )?;
                sequence = h.sequence.unwrap_or_default();
                if !wf && !cancelled && check_cancel.elapsed() >= Duration::from_millis(400) {
                    check_cancel = tokio::time::Instant::now();
                    let asked = timeout(
                        Duration::from_millis(200),
                        required(db)?.cancel_requested(&j.owner),
                    )
                    .await;
                    if matches!(asked, Ok(Ok(true))) {
                        let mut notice = self.envelope(&corr);
                        notice.cancellation = Some(Cancellation {
                            token: Some(token.clone()),
                            reason: Some("CANCELLED".into()),
                            deadline_unix_ms: j.deadline,
                        });
                        self.send(notice).await?;
                        cancelled = true;
                        pending.cancel_all();
                    }
                }
            } else {
                break reply;
            }
        };
        check(result.correlation_id.as_ref() == Some(&corr))?;
        self.decode_completion(&j.handler, j.base, &token, recorded.as_ref(), result)
    }
    pub async fn ack(&mut self, j: &Claim, answer: &Ack) -> Result<()> {
        let mut reply = self.envelope(&j.owner.token.attempt_id);
        reply.completion_ack = Some(CompletionAck {
            token: Some(Token::from(&j.owner.token)),
            status: Some(ack_status(answer)),
            revision: answer.revision,
        });
        self.send(reply).await
    }
    async fn offer_slot(
        slot_idx: usize,
        events: &mpsc::Sender<Event>,
        offers: &mut FuturesUnordered<BoxFuture<'static, (usize, Result<Job>)>>,
    ) -> Result<()> {
        let (tx, rx) = oneshot::channel();
        events
            .send(Event::Available(slot_idx, tx))
            .await
            .map_err(Error::other)?;
        offers.push(Box::pin(async move {
            (slot_idx, rx.await.map_err(Error::other))
        }));
        Ok(())
    }
    async fn dispatch_job(
        &self,
        db: &Arc<dyn Journal>,
        writer: &mut tokio::net::unix::OwnedWriteHalf,
        slot_idx: usize,
        job: Job,
        state: &mut ServeState,
    ) -> Result<bool> {
        let Job {
            request: j,
            claimed,
        } = job;
        let budget = Duration::from_millis(j.budget_ms);
        let policy: LeasePolicy = db.lease_policy().validate()?;
        if claimed.elapsed() >= policy.duration.min(budget) {
            return Err(Error::other("expired dispatch"));
        }
        let owner = &j.owner;
        let token = &owner.token;
        if token.step_id == "s1" && fault("before-send") {
            std::fs::remove_file("/tmp/before-send")?;
            check(
                db.finish(owner, j.base, &json!({"not_sent":true}))
                    .await?
                    .status
                    == FinishStatus::Committed,
            )?;
            println!("not sent {}", json!(token));
            return Ok(false);
        }
        let (corr, wire_token, recorded, env) = self.task_envelope(&j)?;
        let job = PendingJob::from(j);
        check(!state.in_flight.contains_key(&corr) && !state.committing.contains_key(&corr))?;
        let frame = env.frame()?;
        drop(env);
        writer.write_all(&frame).await?;
        let (done_tx, done_rx) = watch::channel(false);
        let renew_db = db.clone();
        let renew_owner = job.owner.clone();
        let renew_corr = corr.clone();
        spawn_with_cancel(
            &mut state.tasks,
            done_rx.clone(),
            async move { renew_lease(renew_db.as_ref(), &renew_owner, policy, claimed).await },
            move |err| TaskEvent::LeaseLost(renew_corr, err),
        );
        let timeout_corr = corr.clone();
        spawn_with_cancel(
            &mut state.tasks,
            done_rx,
            sleep(budget.saturating_sub(claimed.elapsed())),
            move |()| TaskEvent::Timeout(timeout_corr),
        );
        state.in_flight.insert(
            corr,
            InFlight {
                slot_idx,
                job,
                token: wire_token,
                recorded,
                cancelled: false,
                checking_cancel: false,
                check_cancel: tokio::time::Instant::now(),
                grace_started: false,
                _done: done_tx,
            },
        );
        Ok(true)
    }
    pub async fn serve(
        &mut self,
        db: Arc<dyn Journal>,
        slot_indices: &[usize],
        events: &mpsc::Sender<Event>,
        stop: &mut watch::Receiver<bool>,
    ) -> Result<()> {
        let socket = self
            .socket
            .take()
            .ok_or_else(|| Error::other("executor socket closed"))?;
        let (mut reader, mut writer) = socket.into_split();
        let (rx_tx, mut rx) = mpsc::channel(32);
        let session = self.init.session.clone();
        let id = self.id.clone();
        let reader_task = tokio::spawn(async move {
            loop {
                let msg = read_frame(&mut reader).await.and_then(|msg| {
                    check(
                        msg.env.executor_id.as_ref() == Some(&id)
                            && msg.env.worker_session_id.as_ref() == Some(&session),
                    )?;
                    Ok(msg)
                });
                let failed = msg.is_err();
                if rx_tx.send(msg).await.is_err() || failed {
                    break;
                }
            }
        });
        let result = self
            .serve_loop(db, slot_indices, events, stop, &mut writer, &mut rx)
            .await;
        reader_task.abort();
        let _ = reader_task.await;
        result
    }
}
// The Python executor sends at most three times with a ten-second ACK timeout.
const ACK_WINDOW: Duration = Duration::from_secs(30);
const MAX_RECENT_ACKS: usize = 64;

struct PendingCommit {
    slot_idx: usize,
    token: Token,
    completion: [u8; 32],
}

struct RecentAck {
    corr: String,
    completion: [u8; 32],
    frame: Vec<u8>,
    sent: Instant,
    reported_active: bool,
}

#[derive(Default)]
struct ServeState {
    in_flight: HashMap<String, InFlight>,
    committing: HashMap<String, PendingCommit>,
    recent: VecDeque<RecentAck>,
    tasks: JoinSet<TaskEvent>,
}
impl ServeState {
    fn remember_ack(&mut self, ack: RecentAck) {
        while self
            .recent
            .front()
            .is_some_and(|old| old.sent.elapsed() >= ACK_WINDOW)
        {
            self.recent.pop_front();
        }
        // A busy sibling must not evict an ACK the executor is still waiting for.
        if self.recent.len() >= MAX_RECENT_ACKS {
            let index = self
                .recent
                .iter()
                .position(|old| !old.reported_active)
                .unwrap_or_default();
            self.recent.remove(index);
        }
        self.recent.push_back(ack);
    }

    fn recent_ack(&mut self, corr: &str) -> Option<&mut RecentAck> {
        self.recent
            .iter_mut()
            .rev()
            .find(|ack| ack.corr == corr && ack.sent.elapsed() < ACK_WINDOW)
    }

    fn observe_active(&mut self, active: &[Token]) -> Result<()> {
        for ack in &mut self.recent {
            ack.reported_active = false;
        }
        for token in active {
            let id = required(token.attempt_id.as_deref())?;
            if !self.in_flight.contains_key(id) && !self.committing.contains_key(id) {
                required(self.recent_ack(id))?.reported_active = true;
            }
        }
        Ok(())
    }

    fn replay_ack(&mut self, corr: &str, completion: [u8; 32]) -> Result<&[u8]> {
        let ack = self
            .recent_ack(corr)
            .ok_or_else(|| Error::other("unexpected completion"))?;
        check(ack.completion == completion)?;
        Ok(&ack.frame)
    }
}
impl Executor {
    async fn serve_loop(
        &mut self,
        db: Arc<dyn Journal>,
        slot_indices: &[usize],
        events: &mpsc::Sender<Event>,
        stop: &mut watch::Receiver<bool>,
        writer: &mut tokio::net::unix::OwnedWriteHalf,
        rx: &mut mpsc::Receiver<Result<Incoming>>,
    ) -> Result<()> {
        let mut offers: FuturesUnordered<BoxFuture<'static, (usize, Result<Job>)>> =
            FuturesUnordered::new();
        for &slot_idx in slot_indices {
            Self::offer_slot(slot_idx, events, &mut offers).await?;
        }
        let mut state = ServeState::default();
        let mut permits = permits::MuxPermits::default();
        let mut stopping = *stop.borrow();
        let mut sequence = 0u64;
        let mut last_rx = tokio::time::Instant::now();
        if stopping {
            offers.clear();
        }
        loop {
            if stopping && state.in_flight.is_empty() && state.committing.is_empty() {
                let mut msg = self.envelope(&self.id);
                msg.drain = Some(Drain::default());
                writer.write_all(&msg.frame()?).await?;
                let drain_id = self.id.clone();
                // An ACK lost just before Drain can take two retries to reach Python.
                timeout(ACK_WINDOW, async {
                    loop {
                        let Incoming {
                            env: reply,
                            completion,
                        } = rx
                            .recv()
                            .await
                            .ok_or_else(|| Error::other("executor EOF"))??;
                        if reply.heartbeat.is_some() {
                            continue;
                        }
                        if let Some(digest) = completion {
                            let corr = required(reply.correlation_id)?;
                            writer.write_all(state.replay_ack(&corr, digest)?).await?;
                            continue;
                        }
                        check(
                            reply.correlation_id.as_ref() == Some(&drain_id)
                                && required(reply.drained)?.teardown_error.is_none(),
                        )?;
                        break Ok::<(), Error>(());
                    }
                })
                .await
                .map_err(Error::other)??;
                check(self.child.wait().await?.success())?;
                return Ok(());
            }
            let watchdog_deadline = last_rx + HEARTBEAT_WATCHDOG;
            let has_in_flight = !state.in_flight.is_empty();
            tokio::select! {
                biased;
                _ = stop.changed(), if !stopping => {
                    stopping = true;
                    offers.clear();
                }
                Some((slot_idx, job)) = offers.next(), if !offers.is_empty() => {
                    let job = job?;
                    if stopping {
                        if self.init.catalog[&job.request.handler]["pool"] != "workflow" {
                            db.finish(&job.request.owner, job.request.base, &json!({"not_sent":true}))
                                .await?;
                        }
                        continue;
                    }
                    let was_empty = state.in_flight.is_empty();
                    let sent = self
                        .dispatch_job(&db, writer, slot_idx, job, &mut state)
                        .await?;
                    if !sent {
                        Self::offer_slot(slot_idx, events, &mut offers).await?;
                    } else if was_empty {
                        last_rx = tokio::time::Instant::now();
                    }
                }
                Some((permit_id, token, granted)) = permits.next(), if !permits.is_empty() => {
                    let mut reply = self.envelope(&permit_id);
                    reply.permit_reply = Some(PermitReply {
                        token: Some(token),
                        granted: granted.then_some(Empty {}),
                        denied: (!granted).then(|| Failure {
                            code: Some("DENIED".into()),
                            ..Default::default()
                        }),
                    });
                    writer.write_all(&reply.frame()?).await?;
                }
                Some(joined) = state.tasks.join_next(), if !state.tasks.is_empty() => {
                    match joined.map_err(Error::other)? {
                        TaskEvent::LeaseLost(corr, err) => {
                            if self.slots == 1 {
                                return Err(err);
                            }
                            if let Some(entry) = state.in_flight.get_mut(&corr) {
                                if !entry.cancelled {
                                    let mut notice = self.envelope(&corr);
                                    notice.cancellation = Some(Cancellation {
                                        token: Some(entry.token.clone()),
                                        reason: Some("LEASE_LOST".into()),
                                        deadline_unix_ms: entry.job.deadline,
                                    });
                                    writer.write_all(&notice.frame()?).await?;
                                    entry.cancelled = true;
                                }
                                permits.cancel_for(&corr);
                                if !entry.grace_started {
                                    entry.grace_started = true;
                                    let grace_corr = corr.clone();
                                    spawn_with_cancel(
                                        &mut state.tasks,
                                        entry._done.subscribe(),
                                        sleep(LEASE_TIMEOUT_GRACE),
                                        move |()| TaskEvent::GraceExpired(grace_corr, err),
                                    );
                                }
                            }
                        }
                        TaskEvent::Timeout(corr) => {
                            let err = Error::other("attempt timeout");
                            if self.slots == 1 {
                                return Err(err);
                            }
                            if let Some(entry) = state.in_flight.get_mut(&corr) {
                                if !entry.cancelled {
                                    let mut notice = self.envelope(&corr);
                                    notice.cancellation = Some(Cancellation {
                                        token: Some(entry.token.clone()),
                                        reason: Some("TIMEOUT".into()),
                                        deadline_unix_ms: entry.job.deadline,
                                    });
                                    writer.write_all(&notice.frame()?).await?;
                                    entry.cancelled = true;
                                }
                                permits.cancel_for(&corr);
                                if !entry.grace_started {
                                    entry.grace_started = true;
                                    let grace_corr = corr.clone();
                                    spawn_with_cancel(
                                        &mut state.tasks,
                                        entry._done.subscribe(),
                                        sleep(LEASE_TIMEOUT_GRACE),
                                        move |()| TaskEvent::GraceExpired(grace_corr, err),
                                    );
                                }
                            }
                        }
                        TaskEvent::GraceExpired(corr, err) => {
                            if state.in_flight.contains_key(&corr) {
                                return Err(err);
                            }
                        }
                        TaskEvent::CancelCheck(corr, requested) => {
                            if let Some(entry) = state.in_flight.get_mut(&corr) {
                                entry.checking_cancel = false;
                                entry.check_cancel = tokio::time::Instant::now();
                                if requested && !entry.cancelled {
                                    let mut notice = self.envelope(&corr);
                                    notice.cancellation = Some(Cancellation {
                                        token: Some(entry.token.clone()),
                                        reason: Some("CANCELLED".into()),
                                        deadline_unix_ms: entry.job.deadline,
                                    });
                                    writer.write_all(&notice.frame()?).await?;
                                    entry.cancelled = true;
                                    permits.cancel_for(&corr);
                                }
                            }
                        }
                        TaskEvent::Finished { corr, answer } => {
                            let pending = state
                                .committing
                                .remove(&corr)
                                .ok_or_else(|| Error::other("unknown completion"))?;
                            let mut ack_env = self.envelope(&corr);
                            ack_env.completion_ack = Some(CompletionAck {
                                token: Some(pending.token),
                                status: Some(ack_status(&answer)),
                                revision: answer.revision,
                            });
                            let frame = ack_env.frame()?;
                            writer.write_all(&frame).await?;
                            state.remember_ack(RecentAck {
                                corr,
                                completion: pending.completion,
                                frame,
                                sent: Instant::now(),
                                reported_active: false,
                            });
                            if !stopping {
                                Self::offer_slot(pending.slot_idx, events, &mut offers).await?;
                            }
                        }
                    }
                }
                msg = rx.recv() => {
                    let Incoming { env: reply, completion } = msg.ok_or_else(|| Error::other("executor EOF"))??;
                    if let Some(req) = reply.permit_request {
                        let attempt_id = required(req.token.as_ref().and_then(|t| t.attempt_id.as_deref()))?;
                        let entry = state
                            .in_flight
                            .get(attempt_id)
                            .ok_or_else(|| Error::other("unknown permit task"))?;
                        check(entry.recorded.is_none() && req.token.as_ref() == Some(&entry.token))?;
                        permits.request(
                            db.clone(),
                            entry.job.owner.clone(),
                            required(reply.correlation_id)?,
                            entry.token.clone(),
                            req,
                            entry.cancelled,
                        )?;
                    } else if let Some(cancel_token) = reply.permit_cancel {
                        check(self.pools.iter().any(|p| p != "workflow"))?;
                        permits.cancel(&required(reply.correlation_id)?, &cancel_token)?;
                    } else if let Some(h) = reply.heartbeat {
                        let seq = h.sequence.unwrap_or_default();
                        check(seq > sequence)?;
                        check(h.free_slots.is_none_or(|f| f <= self.slots as u32))?;
                        check(h.active.len() <= self.slots)?;
                        state.observe_active(&h.active)?;
                        for t in &h.reported_by_handler {
                            check(h.active.iter().any(|a| a == t))?;
                        }
                        sequence = seq;
                        last_rx = tokio::time::Instant::now();
                        for (corr, entry) in &mut state.in_flight {
                            if entry.recorded.is_none()
                                && !entry.cancelled
                                && !entry.checking_cancel
                                && entry.check_cancel.elapsed() >= Duration::from_millis(400)
                            {
                                entry.checking_cancel = true;
                                let cancel_db = db.clone();
                                let cancel_owner = entry.job.owner.clone();
                                let cancel_corr = corr.clone();
                                spawn_with_cancel(
                                    &mut state.tasks,
                                    entry._done.subscribe(),
                                    async move {
                                        let asked = timeout(
                                            Duration::from_millis(200),
                                            cancel_db.cancel_requested(&cancel_owner),
                                        )
                                        .await;
                                        matches!(asked, Ok(Ok(true)))
                                    },
                                    move |requested| TaskEvent::CancelCheck(cancel_corr, requested),
                                );
                            }
                        }
                    } else if let Some(completion) = completion {
                        let corr = required(reply.correlation_id.clone())?;
                        let Some(entry) = state.in_flight.remove(&corr) else {
                            if let Some(pending) = state.committing.get(&corr) {
                                // The original write will acknowledge this attempt.
                                check(pending.completion == completion)?;
                            } else {
                                writer.write_all(state.replay_ack(&corr, completion)?).await?;
                            }
                            continue;
                        };
                        permits.cancel_for(&corr);
                        let out = self.decode_completion(
                            &entry.job.handler,
                            entry.job.base,
                            &entry.token,
                            entry.recorded.as_ref(),
                            reply,
                        )?;
                        let job = entry.job;
                        let commit_db = db.clone();
                        state.committing.insert(corr.clone(), PendingCommit {
                            slot_idx: entry.slot_idx,
                            token: entry.token,
                            completion,
                        });
                        state.tasks.spawn(async move {
                            let mut answer = loop {
                                match timeout(Duration::from_secs(4), async {
                                    commit_db.finish(&job.owner, job.base, &out).await
                                })
                                .await
                                {
                                    Ok(Ok(answer)) => break answer,
                                    _ => sleep(Duration::from_millis(500)).await,
                                }
                            };
                            if job.owner.token.step_id == "s1"
                                && fault("lose-commit")
                                && let Ok(dup) = commit_db.finish(&job.owner, job.base, &out).await
                                && dup.status == FinishStatus::Duplicate
                            {
                                answer = dup;
                            }
                            println!("ack {} {}", json!(job.owner.token), json!(answer));
                            TaskEvent::Finished { corr, answer }
                        });
                        last_rx = tokio::time::Instant::now();
                    } else {
                        return Err(Error::other("unexpected executor message"));
                    }
                }
                () = sleep_until(watchdog_deadline), if has_in_flight => {
                    return Err(Error::other("Python loop heartbeat timeout"));
                }
            }
        }
    }
    pub async fn stop(&mut self) -> Result<()> {
        let mut msg = self.envelope(&self.id);
        msg.drain = Some(Drain::default());
        self.send(msg).await?;
        let reply = loop {
            let reply = self.read().await?;
            if reply.heartbeat.is_some() {
                continue;
            }
            break reply;
        };
        check(
            reply.correlation_id.as_ref() == Some(&self.id)
                && required(reply.drained)?.teardown_error.is_none(),
        )?;
        check(self.child.wait().await?.success())
    }
}

/// Exercise the actual executor log transport without opening a database.
struct ProbeSink(tokio::sync::mpsc::Sender<String>);

#[async_trait::async_trait]
impl LogSink for ProbeSink {
    async fn store(&self, batch: &LogBatch) -> Result<()> {
        if batch
            .entries
            .iter()
            .any(|entry| entry["message"] == "Finished")
        {
            self.0
                .try_send(batch.attempt_id.clone())
                .map_err(Error::other)?;
        }
        Ok(())
    }
}

pub async fn probe() -> Result<()> {
    let cat: Value = serde_json::from_reader(std::io::stdin())?;
    let init = Arc::new(Session {
        session: "00000000-0000-4000-8000-000000000001".into(),
        catalog: cat,
    });
    let attempt = "00000000-0000-4000-8000-000000000003";
    let j: Claim = serde_json::from_value(
        json!({"session":init.session,"budget_ms":30000,"token":{"namespace":"cloud","tenant_id":"project-1","run_id":init.session,"command_id":"00000000-0000-4000-8000-000000000002","attempt_id":attempt,"step_id":"","epoch":1},"handler":"cloud.prepare_snapshot.v1","input":{"volume_id":"vol-17"},"base":1,"history":[{"seq":1,"event":"WorkflowStarted"}]}),
    )?;
    timeout(Duration::from_secs(8), async {
        let (tx, mut received) = tokio::sync::mpsc::channel(1);
        let mut wf =
            Executor::start("workflow", 1, &init, Some(Arc::new(ProbeSink(tx))), true).await?;
        let mut io = Executor::start("async_io", 1, &init, None, true).await?;
        println!("{}", wf.run(&j, None).await?);
        wf.ack(
            &j,
            &Ack {
                status: FinishStatus::Committed,
                revision: Some(2),
            },
        )
        .await?;
        check(received.recv().await.as_deref() == Some(attempt))?;
        wf.stop().await?;
        io.stop().await
    })
    .await?
}

#[cfg(test)]
mod tests {
    use super::*;
    use queuecumber_core::journal::{Mode, Owner, Permit, Scan, WorkerInfo};
    use std::sync::Mutex;
    use tokio::sync::Notify;

    struct FakeJournal {
        cancel_attempt: Mutex<Option<String>>,
        finished: Mutex<Vec<(String, Value)>>,
        hold: Option<(&'static str, Notify)>,
    }

    impl FakeJournal {
        fn new() -> Self {
            Self {
                cancel_attempt: Mutex::new(None),
                finished: Mutex::new(Vec::new()),
                hold: None,
            }
        }
    }

    #[async_trait::async_trait]
    impl LogSink for FakeJournal {
        async fn store(&self, _batch: &LogBatch) -> Result<()> {
            Ok(())
        }
    }

    #[async_trait::async_trait]
    impl Journal for FakeJournal {
        fn lease_policy(&self) -> LeasePolicy {
            LeasePolicy {
                duration: Duration::from_secs(10),
                renew_after: Duration::from_secs(5),
            }
        }
        async fn init(&self) -> Result<Session> {
            Err(Error::other("unused"))
        }
        async fn scan(
            &self,
            _worker: &WorkerInfo,
            _register: bool,
            _free: &[String],
        ) -> Result<Scan> {
            Ok(Scan {
                pools: vec![],
                delay_ms: 10,
                mode: Mode::Serving,
                generation: 0,
                admit: true,
            })
        }
        async fn drain(&self, _session: &str, _generation: u64) -> Result<()> {
            Ok(())
        }
        async fn drained(&self, _session: &str) -> Result<bool> {
            Ok(true)
        }
        async fn claim(&self, _session: &str, _pool: &str, _capacity: usize) -> Result<Vec<Claim>> {
            Ok(vec![])
        }
        async fn renew(&self, _owner: &Owner) -> Result<bool> {
            Ok(true)
        }
        async fn finish(&self, owner: &Owner, _base: u64, outcome: &Value) -> Result<Ack> {
            self.finished
                .lock()
                .unwrap()
                .push((owner.token.attempt_id.clone(), outcome.clone()));
            if let Some((attempt, release)) = &self.hold
                && owner.token.attempt_id == *attempt
            {
                release.notified().await;
            }
            Ok(Ack {
                status: FinishStatus::Committed,
                revision: Some(2),
            })
        }
        async fn cancel_requested(&self, owner: &Owner) -> Result<bool> {
            Ok(self.cancel_attempt.lock().unwrap().as_deref()
                == Some(owner.token.attempt_id.as_str()))
        }
        async fn permit(
            &self,
            _owner: &Owner,
            _correlation: &str,
            _policy: &str,
            _key: &str,
        ) -> Result<Permit> {
            Ok(Permit::Granted)
        }
        async fn demand(&self, _queue: &str, _pool: &str, _build: &str) -> Result<bool> {
            Ok(false)
        }
        async fn listen(&self, _session: &str, _wake: watch::Sender<bool>) -> Result<()> {
            Ok(())
        }
    }

    fn make_executor(slots: usize) -> (Executor, UnixStream, String, String) {
        let session = "00000000-0000-4000-8000-000000000001".to_string();
        let id = "00000000-0000-4000-8000-000000000002".to_string();
        let (parent, peer) = UnixStream::pair().unwrap();
        let child = Command::new("sh")
            .args(["-c", "exit 0"])
            .kill_on_drop(true)
            .spawn()
            .unwrap();
        let catalog = json!({
            "io": {
                "pool": "async_io",
                "kind": "activity",
                "input": "str",
                "output": "str",
                "registration": "reg-io",
            }
        });
        let ex = Executor {
            child,
            socket: Some(parent),
            init: Arc::new(Session {
                session: session.clone(),
                catalog,
            }),
            id: id.clone(),
            pools: vec!["async_io".into()],
            slots,
        };
        (ex, peer, session, id)
    }

    fn make_job(session: &str, attempt: &str) -> Job {
        Job {
            request: Claim {
                owner: Owner {
                    session: session.into(),
                    token: queuecumber_core::journal::Token {
                        namespace: "cloud".into(),
                        tenant_id: "t1".into(),
                        run_id: "00000000-0000-4000-8000-000000000010".into(),
                        command_id: "00000000-0000-4000-8000-000000000011".into(),
                        attempt_id: attempt.into(),
                        epoch: 1,
                        step_id: "s1".into(),
                    },
                },
                base: 1,
                handler: "io".into(),
                input: json!("ok"),
                budget_ms: 10_000,
                deadline: None,
                previous: None,
                history: None,
                effect: Some("eff-1".into()),
                number: Some(1),
                reconcile: false,
            },
            claimed: Instant::now(),
        }
    }

    fn peer_env(session: &str, id: &str, corr: &str) -> Envelope {
        Envelope {
            protocol_major: Some(MAJOR),
            worker_session_id: Some(session.into()),
            executor_id: Some(id.into()),
            correlation_id: Some(corr.into()),
            ..Default::default()
        }
    }

    #[test]
    fn completion_retries_are_bounded_by_age_and_count() {
        let mut state = ServeState::default();
        for n in 0..=MAX_RECENT_ACKS {
            state.remember_ack(RecentAck {
                corr: n.to_string(),
                completion: [1; 32],
                frame: vec![2],
                sent: Instant::now(),
                reported_active: false,
            });
            if n == 0 {
                state
                    .observe_active(&[Token {
                        attempt_id: Some("0".into()),
                        ..Default::default()
                    }])
                    .unwrap();
            }
        }
        assert_eq!(state.recent.len(), MAX_RECENT_ACKS);
        assert!(state.recent_ack("1").is_none());
        assert_eq!(state.replay_ack("0", [1; 32]).unwrap(), &[2]);
        state.recent.front_mut().unwrap().sent -= ACK_WINDOW;
        assert!(state.replay_ack("0", [1; 32]).is_err());
    }

    async fn dispatch_activity(
        rx: &mut mpsc::Receiver<Event>,
        peer: &mut UnixStream,
        session: &str,
        id: &str,
        attempt: &str,
    ) -> Envelope {
        let Event::Available(_, offer) = rx.recv().await.unwrap() else {
            panic!("expected Available");
        };
        offer.send(make_job(session, attempt)).unwrap();
        let task = receive(peer)
            .await
            .unwrap()
            .activity_task
            .unwrap()
            .task
            .unwrap();
        let mut reply = peer_env(session, id, attempt);
        reply.activity_completion = Some(ActivityCompletion {
            token: task.token,
            success: Some(payload(&json!("ok"), &json!("str")).unwrap()),
            ..Default::default()
        });
        reply
    }

    #[tokio::test]
    async fn completion_retries_during_commit_after_ack_and_during_drain() {
        timeout(Duration::from_secs(3), exercise_completion_retries())
            .await
            .expect("expected both completions, replayed ACKs and drain");
    }

    async fn exercise_completion_retries() {
        let (mut ex, mut peer, session, id) = make_executor(2);
        let slow = "00000000-0000-4000-8000-000000000301";
        let fast = "00000000-0000-4000-8000-000000000302";
        let db = Arc::new(FakeJournal {
            hold: Some((slow, Notify::new())),
            ..FakeJournal::new()
        });
        let (tx, mut rx) = mpsc::channel(8);
        let (stop_tx, mut stop_rx) = watch::channel(false);
        let journal = db.clone();
        let mut serve =
            tokio::spawn(async move { ex.serve(journal, &[0, 1], &tx, &mut stop_rx).await });
        let first = dispatch_activity(&mut rx, &mut peer, &session, &id, slow).await;
        let sibling = dispatch_activity(&mut rx, &mut peer, &session, &id, fast).await;
        let frame = first.frame().unwrap();
        peer.write_all(&frame).await.unwrap();
        peer.write_all(&frame).await.unwrap();
        peer.write_all(&sibling.frame().unwrap()).await.unwrap();

        // The sibling's ACK shows the retry was processed while the first write was held.
        let ack = tokio::select! {
            biased;
            result = &mut serve => panic!("executor stopped during retry: {result:?}"),
            ack = receive(&mut peer) => ack.unwrap(),
        };
        assert_eq!(ack.correlation_id.as_deref(), Some(fast));
        db.hold.as_ref().unwrap().1.notify_one();
        let original = receive(&mut peer).await.unwrap();
        assert_eq!(original.correlation_id.as_deref(), Some(slow));
        let ack = original.completion_ack.as_ref().unwrap();
        assert_eq!(ack.status, Some(1));
        assert_eq!(ack.revision, Some(2));

        // Simulate losing the ACK, then another retry crossing the drain request.
        peer.write_all(&frame).await.unwrap();
        assert_eq!(receive(&mut peer).await.unwrap(), original);
        stop_tx.send_replace(true);
        assert!(receive(&mut peer).await.unwrap().drain.is_some());
        peer.write_all(&frame).await.unwrap();
        assert_eq!(receive(&mut peer).await.unwrap(), original);
        let mut drained = peer_env(&session, &id, &id);
        drained.drained = Some(Drained::default());
        peer.write_all(&drained.frame().unwrap()).await.unwrap();
        serve.await.unwrap().unwrap();
        assert_eq!(db.finished.lock().unwrap().len(), 2);
        assert_eq!(rx.len(), 2);
    }

    #[tokio::test]
    async fn completion_retries_reject_changed_token_or_payload() {
        for change_token in [false, true] {
            let (mut ex, mut peer, session, id) = make_executor(1);
            let db = Arc::new(FakeJournal::new());
            let (tx, mut rx) = mpsc::channel(4);
            let (_stop_tx, mut stop_rx) = watch::channel(false);
            let journal = db.clone();
            let serve =
                tokio::spawn(async move { ex.serve(journal, &[0], &tx, &mut stop_rx).await });
            let attempt = "00000000-0000-4000-8000-000000000303";
            let mut reply = dispatch_activity(&mut rx, &mut peer, &session, &id, attempt).await;
            peer.write_all(&reply.frame().unwrap()).await.unwrap();
            assert!(receive(&mut peer).await.unwrap().completion_ack.is_some());
            let completion = reply.activity_completion.as_mut().unwrap();
            if change_token {
                completion.token.as_mut().unwrap().epoch = Some(2);
            } else {
                completion.success = Some(payload(&json!("other"), &json!("str")).unwrap());
            }
            peer.write_all(&reply.frame().unwrap()).await.unwrap();
            timeout(Duration::from_secs(1), serve)
                .await
                .unwrap()
                .unwrap()
                .unwrap_err();
            assert_eq!(db.finished.lock().unwrap().len(), 1);
        }
    }

    #[tokio::test]
    async fn multislot_concurrent_cancel_and_drain() {
        let (mut ex, mut peer, session, id) = make_executor(3);
        let db = Arc::new(FakeJournal::new());
        let (tx, mut rx) = mpsc::channel(16);
        let (stop_tx, mut stop_rx) = watch::channel(false);
        let a1 = "00000000-0000-4000-8000-000000000101";
        let a2 = "00000000-0000-4000-8000-000000000102";
        *db.cancel_attempt.lock().unwrap() = Some(a1.into());

        let db_serve = db.clone();
        let serve = tokio::spawn(async move {
            let res = ex.serve(db_serve, &[0, 1, 2], &tx, &mut stop_rx).await;
            ex.kill().await;
            res
        });

        let mut offers = HashMap::new();
        for _ in 0..3 {
            let Event::Available(slot, offer) = rx.recv().await.unwrap() else {
                panic!("expected Available");
            };
            offers.insert(slot, offer);
        }
        offers
            .remove(&0)
            .unwrap()
            .send(make_job(&session, a1))
            .unwrap();
        offers
            .remove(&1)
            .unwrap()
            .send(make_job(&session, a2))
            .unwrap();

        let t1 = receive(&mut peer)
            .await
            .unwrap()
            .activity_task
            .unwrap()
            .task
            .unwrap()
            .token
            .unwrap();
        let t2 = receive(&mut peer)
            .await
            .unwrap()
            .activity_task
            .unwrap()
            .task
            .unwrap()
            .token
            .unwrap();
        assert_eq!(t1.attempt_id.as_deref(), Some(a1));
        assert_eq!(t2.attempt_id.as_deref(), Some(a2));

        // Wait past the 400ms cancel check interval, then send one heartbeat listing both.
        sleep(Duration::from_millis(450)).await;
        let mut hb = peer_env(&session, &id, &id);
        hb.heartbeat = Some(Heartbeat {
            sequence: Some(1),
            free_slots: Some(1),
            active: vec![t1.clone(), t2.clone()],
            reported_by_handler: vec![t2.clone()],
        });
        peer.write_all(&hb.frame().unwrap()).await.unwrap();

        // Only a1 should be cancelled; sibling a2 stays untouched.
        let cancel_msg = receive(&mut peer).await.unwrap();
        assert_eq!(cancel_msg.correlation_id.as_deref(), Some(a1));
        assert_eq!(
            cancel_msg
                .cancellation
                .unwrap()
                .token
                .unwrap()
                .attempt_id
                .as_deref(),
            Some(a1)
        );

        // Initiate Drain while BOTH tasks are still active.
        stop_tx.send_replace(true);
        // Unused offer on slot 2 must be closed immediately (never accepts new work after drain).
        timeout(Duration::from_secs(1), offers.remove(&2).unwrap().closed())
            .await
            .expect("unused offer should close on drain");

        // Complete both tasks and verify acks arrive before Drain.
        for (attempt, tok, val) in [(a1, t1, "cancelled"), (a2, t2, "ok")] {
            let mut comp = peer_env(&session, &id, attempt);
            comp.activity_completion = Some(ActivityCompletion {
                token: Some(tok),
                success: Some(Payload {
                    codec: Some("json".into()),
                    schema_id: Some("str".into()),
                    inline_data: Some(serde_json::to_vec(&val).unwrap()),
                    blob: None,
                }),
                ..Default::default()
            });
            peer.write_all(&comp.frame().unwrap()).await.unwrap();
        }
        let mut acked = vec![];
        for _ in 0..2 {
            let ack = receive(&mut peer).await.unwrap();
            assert!(ack.completion_ack.is_some());
            acked.push(ack.correlation_id.unwrap());
        }
        acked.sort();
        assert_eq!(acked, vec![a1.to_string(), a2.to_string()]);

        // Now Drain must arrive; send Drained.
        let drain = receive(&mut peer).await.unwrap();
        assert!(drain.drain.is_some());
        let mut drained = peer_env(&session, &id, drain.correlation_id.as_deref().unwrap());
        drained.drained = Some(Drained::default());
        peer.write_all(&drained.frame().unwrap()).await.unwrap();
        drop(peer);
        serve.await.unwrap().expect("drain should succeed cleanly");
        assert_eq!(db.finished.lock().unwrap().len(), 2);
    }

    #[tokio::test]
    async fn multislot_crash_drops_unused_offers_without_lease_inheritance() {
        let (mut ex, mut peer, session, _id) = make_executor(2);
        let db = Arc::new(FakeJournal::new());
        let (tx, mut rx) = mpsc::channel(8);
        let (_stop_tx, mut stop_rx) = watch::channel(false);
        let serve = tokio::spawn(async move {
            let res = ex.serve(db, &[0, 1], &tx, &mut stop_rx).await;
            ex.kill().await;
            res
        });

        let Event::Available(slot0, offer0) = rx.recv().await.unwrap() else {
            panic!("expected Available");
        };
        let Event::Available(slot1, offer1) = rx.recv().await.unwrap() else {
            panic!("expected Available");
        };
        assert_ne!(slot0, slot1);
        offer0
            .send(make_job(&session, "00000000-0000-4000-8000-000000000201"))
            .unwrap();
        let _ = receive(&mut peer).await.unwrap();
        // Simulate sudden executor crash (EOF).
        drop(peer);
        let err = serve.await.unwrap().unwrap_err();
        assert!(
            err.kind() == std::io::ErrorKind::UnexpectedEof
                || err.to_string().to_lowercase().contains("eof"),
            "unexpected error: {err}"
        );
        // Unused offer belonging to dead child must reject sends (no lease inheritance).
        assert!(offer1.is_closed());
        assert!(
            offer1
                .send(make_job(&session, "00000000-0000-4000-8000-000000000202"))
                .is_err()
        );
    }
}
