use crate::wire::*;
use serde_json::{Value, json};
use std::{
    io::{Error, Result},
    os::{fd::OwnedFd, unix::net::UnixStream as Pair},
    process::Stdio,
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
fn invocation(row: &Value, cat: &Value) -> Result<Invocation> {
    let name = string(&row["handler"])?;
    let def = &cat[&name];
    Ok(Invocation {
        handler: Some(name),
        registration_id: Some(string(
            row.get("registration").unwrap_or(&def["registration"]),
        )?),
        queue: Some(def["queue"].as_str().unwrap_or("default").into()),
        input: Some(payload(&row["input"], &def["input"])?),
        ..Default::default()
    })
}
fn recorded(row: &Value, cat: &Value) -> Result<WorkflowCommand> {
    let mut c = WorkflowCommand {
        step_id: Some(string(&row["step_id"])?),
        ..Default::default()
    };
    match row["kind"].as_str() {
        Some("sleep") => {
            c.sleep = Some(Timer {
                delay_ms: row["duration_ms"].as_u64(),
            })
        }
        Some("read_clock") => c.read_clock = Some(Empty {}),
        Some("compensate") => c.compensate = Some(Empty {}),
        Some("start_child") => c.start_child = Some(invocation(row, cat)?),
        Some("wait_child") => {
            c.wait_child = Some(ChildWait {
                start_step_id: Some(string(&row["start"])?),
            })
        }
        Some("wait_signal") => {
            let schema = string(&row["schema"])?;
            let ms = row["timeout_ms"].as_u64();
            c.wait_signal = Some(SignalWait {
                signal: Some(SignalDescriptor {
                    name: Some(schema.clone()),
                    schema_id: Some(schema),
                }),
                timeout_ms: ms,
                unbounded: ms.is_none().then_some(Empty {}),
            });
        }
        Some("gather") => {
            let mut branches = vec![];
            for b in required(row["branches"].as_array())? {
                branches.push(Branch {
                    step_id: Some(string(&b["step_id"])?),
                    child: Some(invocation(b, cat)?),
                    activity: None,
                });
            }
            c.gather = Some(Gather {
                branches,
                concurrency: Some(
                    required(row["concurrency"].as_u64())?
                        .try_into()
                        .map_err(Error::other)?,
                ),
            });
        }
        Some("defer_compensation") => {
            c.defer_compensation = Some(Compensation {
                activity: Some(invocation(row, cat)?),
                on_failure: Some(if row["on_failure"] == "STOP" { 1 } else { 2 }),
            })
        }
        None => c.schedule_activity = Some(invocation(row, cat)?),
        _ => return Err(Error::other("invalid stored command")),
    }
    Ok(c)
}
fn history(job: &Value, cat: &Value) -> Result<Vec<HistoryEvent>> {
    let mut events = vec![];
    let mut outputs = std::collections::HashMap::new();
    for row in required(job["history"].as_array())? {
        let step = row["step_id"].as_str().unwrap_or_default();
        let kind = string(&row["event"])?;
        let mut e = HistoryEvent {
            child_run_id: row["child"].as_str().map(String::from),
            signal_id: row["signal_id"]
                .as_str()
                .or(row["id"].as_str())
                .map(String::from),
            seq: row["seq"].as_u64(),
            kind: Some(kind.clone()),
            step_id: Some(step.into()),
            attempt_id: row["attempt"].as_str().map(String::from),
            occurred_at_unix_ms: row["at"].as_i64(),
            ..Default::default()
        };
        match kind.as_str() {
            "CommandRecorded" => {
                if let Some(name) = row["handler"].as_str() {
                    outputs.insert(step, &cat[name]["output"]);
                }
                e.recorded = Some(recorded(row, cat)?);
            }
            "ChildStarted" => {
                e.child_run_id = Some(string(&row["value"])?);
                e.marker = Some(Empty {});
            }
            "ChildFailed" => {
                e.failure = Some(Failure {
                    code: Some(string(&row["status"])?),
                    ..Default::default()
                })
            }
            "ChildSucceeded" | "ClockRead" | "SignalConsumed" | "GatherCompleted"
            | "ChildResult" | "Compensated" => {
                e.value = Some(payload(&row["value"], &json!("answer.v1"))?)
            }
            "ActivitySucceeded" => {
                e.value = Some(payload(
                    &row["value"],
                    required(outputs.get(step).copied())?,
                )?)
            }
            "ActivityFailed" => {
                e.failure = Some(Failure {
                    code: Some(string(&row["value"])?),
                    ..Default::default()
                })
            }
            "WorkflowStarted"
            | "TimerFired"
            | "RetryScheduled"
            | "Wake"
            | "NeedsReview"
            | "Resolved"
            | "SignalTimedOut"
            | "SignalReceived"
            | "CompensationStopped"
            | "CompensationResumed" => e.marker = Some(Empty {}),
            _ => return Err(Error::other("unknown history event")),
        }
        events.push(e);
    }
    Ok(events)
}
fn call(inv: Invocation, cat: &Value, kind: &str, step: &str) -> Result<Value> {
    let name = required(inv.handler)?;
    let def = &cat[&name];
    check(
        def["kind"] == kind
            && inv.registration_id.as_deref() == def["registration"].as_str()
            && inv.queue.as_deref() == Some(def["queue"].as_str().unwrap_or("default"))
            && inv.concurrency_key.is_none()
            && inv.fairness_key.is_none()
            && inv.deduplication_key.is_none()
            && inv.lock_key.is_none(),
    )?;
    Ok(
        json!({"step_id":step,"handler":name,"registration":def["registration"],"input":unpack(required(inv.input)?,&def["input"])?}),
    )
}
fn decision(c: WorkflowCommand, cat: &Value) -> Result<Value> {
    let step = required(c.step_id)?;
    let mut v = json!({"step_id":step});
    if let Some(t) = c.sleep {
        let ms = t.delay_ms.unwrap_or_default();
        check(i64::try_from(ms).is_ok())?;
        v["kind"] = json!("sleep");
        v["duration_ms"] = json!(ms);
    } else if c.read_clock.is_some() {
        v["kind"] = json!("read_clock");
    } else if c.compensate.is_some() {
        v["kind"] = json!("compensate");
    } else if let Some(i) = c.start_child {
        v = call(i, cat, "workflow", &step)?;
        v["kind"] = json!("start_child");
    } else if let Some(w) = c.wait_child {
        v["kind"] = json!("wait_child");
        v["start"] = json!(required(w.start_step_id)?);
    } else if let Some(w) = c.wait_signal {
        let signal = required(w.signal)?;
        check(signal.name == signal.schema_id)?;
        v["kind"] = json!("wait_signal");
        v["schema"] = json!(required(signal.schema_id)?);
        v["timeout_ms"] = json!(w.timeout_ms);
    } else if let Some(g) = c.gather {
        let mut branches = vec![];
        for (n, b) in g.branches.into_iter().enumerate() {
            let id = format!("{step}/b{n}");
            check(required(b.step_id)? == id)?;
            branches.push(call(required(b.child)?, cat, "workflow", &id)?);
        }
        check(!branches.is_empty() && g.concurrency.unwrap_or_default() > 0)?;
        v["kind"] = json!("gather");
        v["branches"] = json!(branches);
        v["concurrency"] = json!(g.concurrency);
    } else if let Some(d) = c.defer_compensation {
        v = call(required(d.activity)?, cat, "activity", &step)?;
        v["kind"] = json!("defer_compensation");
        v["on_failure"] = json!(match d.on_failure {
            Some(1) => "STOP",
            Some(2) => "CONTINUE",
            _ => return Err(Error::other("compensation policy")),
        });
    } else {
        v = call(required(c.schedule_activity)?, cat, "activity", &step)?;
        v.as_object_mut().unwrap().remove("registration");
    }
    Ok(v)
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
    pub async fn start(pool: &str, init: &Value) -> Result<Self> {
        let (parent, child) = Pair::pair()?;
        parent.set_nonblocking(true)?;
        let session = string(&init["session"])?;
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
        let spawning = std::time::Instant::now();
        let process = command
            .args(["-m", "queuecumber.executor", pool, &session, &id])
            .stdin(Stdio::from(OwnedFd::from(child)))
            .stdout(if init["probe"] == true {
                Stdio::null()
            } else {
                Stdio::inherit()
            })
            .kill_on_drop(true)
            .spawn()?;
        // Command retains the child socket. Release it before waiting for Ready or EOF.
        drop(command);
        let mut ex = Self {
            child: process,
            socket: UnixStream::from_std(parent)?,
            id,
            session,
            catalog: init["catalog"].clone(),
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
            protocol_major: Some(1),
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
        let n = self.socket.read_u32().await? as usize;
        check((1..=MAX).contains(&n))?;
        let mut b = vec![0; n];
        self.socket.read_exact(&mut b).await?;
        let env = Envelope::parse(&b)?;
        env.validate()?;
        check(
            env.executor_id.as_ref() == Some(&self.id)
                && env.worker_session_id.as_ref() == Some(&self.session),
        )?;
        Ok(env)
    }
    pub async fn run(&mut self, j: &Value) -> Result<Value> {
        let token: Token = serde_json::from_value(j["token"].clone())?;
        let name = string(&j["handler"])?;
        let def = &self.catalog[&name];
        check(def["pool"] == self.pool)?;
        let schema = def["output"].clone();
        let corr = required(token.attempt_id.clone())?;
        let task = Task {
            token: Some(token.clone()),
            handler: Some(name),
            input: Some(payload(&j["input"], &def["input"])?),
            registration_id: Some(string(&def["registration"])?),
            deadline_unix_ms: j["deadline"].as_i64(),
            traceparent: j["previous"]
                .as_str()
                .map(|id| format!("00-{id}-{}-01", &id[16..])),
        };
        let mut env = self.envelope(&corr);
        let wf = self.pool == "workflow";
        if wf {
            env.workflow_activation = Some(WorkflowActivation {
                task: Some(task),
                base_revision: j["base"].as_u64(),
                history: history(j, &self.catalog)?,
                more_pages: None,
            });
        } else {
            env.activity_task = Some(ActivityTask {
                task: Some(task),
                effect_id: Some(string(&j["effect"])?),
                attempt_number: Some(
                    required(j["number"].as_u64())?
                        .try_into()
                        .map_err(Error::other)?,
                ),
                heartbeat_timeout_ms: def["heartbeat_ms"].as_u64(),
                reconcile: j["reconcile"].as_bool(),
                cancel_policy: Some("WAIT".into()),
            });
        }
        self.send(env).await?;
        let mut sequence = 0;
        let mut check_cancel = tokio::time::Instant::now();
        let mut cancelled = false;
        let result = loop {
            let reply = timeout(Duration::from_secs(2), self.read())
                .await
                .map_err(|_| Error::other("Python loop heartbeat timeout"))??;
            if let Some(req) = reply.permit_request {
                check(!wf && req.token.as_ref() == Some(&token))?;
                let id = required(reply.correlation_id)?;
                let ask = json!({"session":j["session"],"token":j["token"],"correlation":id,"policy":required(req.policy)?,"key":required(req.key)?});
                let result = timeout(Duration::from_millis(500), async {
                    crate::postgres::Db::new().await?.call("permit", &ask).await
                })
                .await;
                let delay = match result {
                    Ok(Ok(v)) => v.as_i64().unwrap_or(-1),
                    _ => 250,
                };
                let mut reply = self.envelope(&id);
                reply.permit_reply = Some(PermitReply {
                    token: Some(token.clone()),
                    granted: (delay == 0).then_some(Empty {}),
                    denied: (delay != 0).then(|| Failure {
                        code: Some(if delay > 0 { "WAIT" } else { "DENIED" }.into()),
                        retryable: Some(delay > 0),
                        message: Some(delay.to_string()),
                        ..Default::default()
                    }),
                });
                self.send(reply).await?;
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
                    let owner = json!({"session":j["session"],"token":j["token"]});
                    let asked = timeout(Duration::from_millis(200), async {
                        crate::postgres::Db::new()
                            .await?
                            .call("cancel_requested", &owner)
                            .await
                    })
                    .await;
                    if matches!(asked, Ok(Ok(Value::Bool(true)))) {
                        let mut notice = self.envelope(&corr);
                        notice.cancellation = Some(Cancellation {
                            token: Some(token.clone()),
                            reason: Some("CANCELLED".into()),
                            deadline_unix_ms: j["deadline"].as_i64(),
                        });
                        self.send(notice).await?;
                        cancelled = true;
                    }
                }
            } else {
                break reply;
            }
        };
        check(result.correlation_id.as_ref() == Some(&corr))?;
        let mut deferred = vec![];
        let (mut returned, success, failure, other) = if wf {
            let mut c = required(result.workflow_completion)?;
            check(c.base_revision == j["base"].as_u64())?;
            let next = if c.waiting.is_some() {
                Some(required(c.commands.pop())?)
            } else {
                None
            };
            for d in c.commands {
                check(d.defer_compensation.is_some() && c.non_deterministic.is_none())?;
                deferred.push(decision(d, &self.catalog)?);
            }
            let other = if let Some(cmd) = next {
                json!({"command":decision(cmd,&self.catalog)?})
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
    pub async fn ack(&mut self, j: &Value, answer: &Value) -> Result<()> {
        let status = match answer["status"].as_str() {
            Some("COMMITTED") => 1,
            Some("DUPLICATE") => 2,
            Some("STALE") => 3,
            Some("CONFLICT") => 4,
            Some("REVISION_CONFLICT") => 5,
            _ => return Err(Error::other("ack")),
        };
        let mut reply = self.envelope(&string(&j["token"]["attempt_id"])?);
        reply.completion_ack = Some(CompletionAck {
            token: Some(serde_json::from_value(j["token"].clone())?),
            status: Some(status),
            revision: answer["revision"].as_u64(),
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

pub async fn probe() -> Result<()> {
    let cat: Value = serde_json::from_reader(std::io::stdin())?;
    let init = json!({"probe":true,"session":"00000000-0000-4000-8000-000000000001","workflow":"00000000-0000-4000-8000-000000000002","async_io":"00000000-0000-4000-8000-000000000003","catalog":cat});
    let j = json!({"token":{"namespace":"cloud","tenant_id":"project-1","run_id":init["session"],"command_id":init["workflow"],"attempt_id":init["async_io"],"step_id":"","epoch":1},"handler":"cloud.prepare_snapshot.v1","input":{"volume_id":"vol-17"},"base":1,"history":[{"seq":1,"event":"WorkflowStarted"}]});
    timeout(Duration::from_secs(8), async {
        let mut wf = Executor::start("workflow", &init).await?;
        let mut io = Executor::start("async_io", &init).await?;
        println!("{}", wf.run(&j).await?);
        wf.ack(&j, &json!({"status":"COMMITTED","revision":2}))
            .await?;
        wf.stop().await?;
        io.stop().await
    })
    .await?
}
