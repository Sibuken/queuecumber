mod permits;
use crate::wire::*;
use queuecumber_core::{
    Journal, LogBatch, LogSink,
    journal::{Ack, Claim, FinishStatus, Session},
};
use serde_json::{Value, json};
use std::{
    io::{Error, Result},
    os::{fd::OwnedFd, unix::net::UnixStream as Pair},
    process::Stdio,
    sync::Arc,
};
use tokio::{
    io::{AsyncReadExt, AsyncWriteExt},
    net::UnixStream,
    process::{Child, Command},
    time::{Duration, timeout},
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
async fn receive(reader: &mut (impl tokio::io::AsyncRead + Unpin)) -> Result<Envelope> {
    let n = reader.read_u32().await? as usize;
    check((1..=MAX).contains(&n))?;
    let mut b = vec![0; n];
    reader.read_exact(&mut b).await?;
    let env = Envelope::parse(&b)?;
    env.validate()?;
    Ok(env)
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
pub struct Executor {
    child: Child,
    socket: UnixStream,
    session: String,
    id: String,
    catalog: Value,
    pool: String,
}
impl Executor {
    pub async fn start(
        pool: &str,
        init: &Session,
        db: Option<Arc<dyn LogSink>>,
        probe: bool,
    ) -> Result<Self> {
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
                    Ok(())
                });
            }
        }
        let descriptors = crate::telemetry::attach(&mut command, db, !probe)?;
        let spawning = std::time::Instant::now();
        let process = command
            .args(["-m", "queuecumber._runtime.executor", pool, &session, &id])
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
            socket: UnixStream::from_std(parent)?,
            id,
            session,
            catalog: init.catalog.clone(),
            pool: pool.into(),
        };
        let hello = ex.read().await?;
        let corr = required(hello.correlation_id)?;
        let reg = required(hello.register_executor)?;
        check(
            reg.pool.as_deref() == Some(pool)
                && reg.build_id.as_deref() == Some(build.as_str())
                && reg.slots == Some(1)
                && reg.capabilities.is_empty(),
        )?;
        let mut expected: std::collections::HashSet<_> = required(ex.catalog.as_object())?
            .iter()
            .filter(|(_, d)| d["pool"] == pool)
            .map(|(k, _)| k.clone())
            .collect();
        check(!expected.is_empty())?;
        for h in reg.handlers {
            let name = required(h.name)?;
            let def = &ex.catalog[&name];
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
        check(ready.correlation_id == Some(corr) && required(ready.ready)?.slots == Some(1))?;
        eprintln!(
            "executor ready pool={pool} id={} pid={} startup_us={}",
            ex.id,
            ex.pid(),
            spawning.elapsed().as_micros()
        );
        Ok(ex)
    }
    pub fn pid(&self) -> u32 {
        self.child.id().unwrap_or_default()
    }
    pub async fn exited(&mut self) {
        let _ = self.child.wait().await;
    }
    pub async fn kill(&mut self) {
        let _ = self.child.kill().await;
        let _ = self.child.wait().await;
    }
    fn envelope(&self, corr: &str) -> Envelope {
        Envelope {
            protocol_major: Some(MAJOR),
            worker_session_id: Some(self.session.clone()),
            executor_id: Some(self.id.clone()),
            correlation_id: Some(corr.into()),
            ..Default::default()
        }
    }
    async fn send(&mut self, env: Envelope) -> Result<()> {
        self.socket.write_all(&env.frame()?).await
    }
    async fn read(&mut self) -> Result<Envelope> {
        let env = receive(&mut self.socket).await?;
        check(
            env.executor_id.as_ref() == Some(&self.id)
                && env.worker_session_id.as_ref() == Some(&self.session),
        )?;
        Ok(env)
    }
    pub async fn run(&mut self, j: &Claim, db: Option<&dyn Journal>) -> Result<Value> {
        let token = Token::from(&j.owner.token);
        let name = j.handler.clone();
        let def = &self.catalog[&name];
        check(def["pool"] == self.pool)?;
        let schema = def["output"].clone();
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
        let wf = self.pool == "workflow";
        if wf {
            env.workflow_activation = Some(WorkflowActivation {
                task: Some(task),
                base_revision: Some(j.base),
                replay_json: Some(crate::replay::project(
                    j.base,
                    required(j.history.as_deref())?,
                    &self.catalog,
                )?),
                more_pages: None,
            });
        } else {
            env.activity_task = Some(ActivityTask {
                task: Some(task),
                effect_id: Some(required(j.effect.clone())?),
                attempt_number: Some(required(j.number)?),
                heartbeat_timeout_ms: def["heartbeat_ms"].as_u64(),
                reconcile: Some(j.reconcile),
                cancel_policy: Some("WAIT".into()),
            });
        }
        self.send(env).await?;
        let mut sequence = 0;
        let mut check_cancel = tokio::time::Instant::now();
        let mut cancelled = false;
        let mut pending = permits::Pending::default();
        let result = loop {
            let header = self.envelope(&corr);
            let reply = pending.read(&mut self.socket, header, &token).await?;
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
        let mut deferred = vec![];
        let (mut returned, success, failure, other) = if wf {
            let c = required(result.workflow_completion)?;
            check(c.base_revision == Some(j.base))?;
            check(c.non_deterministic.is_none() || c.commands_json.is_none())?;
            let (batch, next) = crate::replay::decisions(
                c.commands_json.as_deref(),
                c.waiting.is_some(),
                required(j.history.as_deref())?,
                &self.catalog,
                &self.catalog[&j.handler],
            )?;
            deferred = batch;
            let other = if let Some(cmd) = next {
                json!({"command":cmd})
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
        check(returned == token)?;
        let mut out = if let Some(p) = success {
            json!({"success":unpack(p,&schema)?})
        } else if let Some(f) = failure {
            json!({"failure":required(f.code)?,"retryable":f.retryable.unwrap_or_default()})
        } else {
            check(!other.is_null())?;
            other
        };
        if !deferred.is_empty() {
            out["deferred"] = json!(deferred);
        }
        Ok(out)
    }
    pub async fn ack(&mut self, j: &Claim, answer: &Ack) -> Result<()> {
        let status = match answer.status {
            FinishStatus::Committed => 1,
            FinishStatus::Duplicate => 2,
            FinishStatus::Stale => 3,
            FinishStatus::Conflict => 4,
            FinishStatus::RevisionConflict => 5,
        };
        let mut reply = self.envelope(&j.owner.token.attempt_id);
        reply.completion_ack = Some(CompletionAck {
            token: Some(Token::from(&j.owner.token)),
            status: Some(status),
            revision: answer.revision,
        });
        self.send(reply).await
    }
    pub async fn stop(&mut self) -> Result<()> {
        let mut msg = self.envelope(&self.id);
        msg.drain = Some(Drain::default());
        self.send(msg).await?;
        let reply = self.read().await?;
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
    let init = Session {
        session: "00000000-0000-4000-8000-000000000001".into(),
        catalog: cat,
    };
    let attempt = "00000000-0000-4000-8000-000000000003";
    let j: Claim = serde_json::from_value(
        json!({"session":init.session,"budget_ms":30000,"token":{"namespace":"cloud","tenant_id":"project-1","run_id":init.session,"command_id":"00000000-0000-4000-8000-000000000002","attempt_id":attempt,"step_id":"","epoch":1},"handler":"cloud.prepare_snapshot.v1","input":{"volume_id":"vol-17"},"base":1,"history":[{"seq":1,"event":"WorkflowStarted"}]}),
    )?;
    timeout(Duration::from_secs(8), async {
        let (tx, mut received) = tokio::sync::mpsc::channel(1);
        let mut wf =
            Executor::start("workflow", &init, Some(Arc::new(ProbeSink(tx))), true).await?;
        let mut io = Executor::start("async_io", &init, None, true).await?;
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
