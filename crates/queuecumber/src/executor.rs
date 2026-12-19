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
fn history(job: &Value, cat: &Value) -> Result<Vec<HistoryEvent>> {
    let mut events = vec![];
    let mut outputs = std::collections::HashMap::new();
    for row in required(job["history"].as_array())? {
        let step = row["step_id"].as_str().unwrap_or_default();
        let kind = string(&row["event"])?;
        let mut e = HistoryEvent {
            seq: row["seq"].as_u64(),
            kind: Some(kind.clone()),
            step_id: Some(step.into()),
            attempt_id: row["attempt"].as_str().map(String::from),
            occurred_at_unix_ms: row["at"].as_i64(),
            ..Default::default()
        };
        match kind.as_str() {
            "CommandRecorded" => {
                let mut cmd = WorkflowCommand {
                    step_id: Some(step.into()),
                    ..Default::default()
                };
                if row["kind"] == "sleep" {
                    cmd.sleep = Some(Timer {
                        delay_ms: row["duration_ms"].as_u64(),
                    });
                } else {
                    let name = string(&row["handler"])?;
                    let def = &cat[&name];
                    outputs.insert(step, &def["output"]);
                    cmd.schedule_activity = Some(Invocation {
                        handler: Some(name),
                        registration_id: Some(string(&def["registration"])?),
                        queue: Some("default".into()),
                        input: Some(payload(&row["input"], &def["input"])?),
                        ..Default::default()
                    });
                }
                e.recorded = Some(cmd);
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
            "WorkflowStarted" | "TimerFired" | "RetryScheduled" | "Wake" | "NeedsReview"
            | "Resolved" => e.marker = Some(Empty {}),
            _ => return Err(Error::other("unknown history event")),
        }
        events.push(e);
    }
    Ok(events)
}
fn decision(c: WorkflowCommand, cat: &Value) -> Result<Value> {
    let step = required(c.step_id)?;
    if let Some(t) = c.sleep {
        let ms = t.delay_ms.unwrap_or_default();
        check(i64::try_from(ms).is_ok())?;
        return Ok(json!({"step_id":step,"kind":"sleep","duration_ms":ms}));
    }
    let inv = required(c.schedule_activity)?;
    let name = required(inv.handler)?;
    let def = &cat[&name];
    check(
        def["kind"] == "activity"
            && inv.registration_id.as_deref() == def["registration"].as_str()
            && inv.queue.as_deref() == Some("default"),
    )?;
    Ok(json!({"step_id":step,"handler":name,"input":unpack(required(inv.input)?,&def["input"])?}))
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
        let id = string(&init[pool])?;
        let process = Command::new("python")
            .args(["-m", "queuecumber.executor", pool, &session, &id])
            .stdin(Stdio::from(OwnedFd::from(child)))
            .stdout(Stdio::inherit())
            .kill_on_drop(true)
            .spawn()?;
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
                && reg.build_id.as_deref() == Some("001")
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
            heartbeat_interval_ms: Some(5000),
            ..Default::default()
        });
        ex.send(reply).await?;
        let ready = ex.read().await?;
        check(ready.correlation_id == Some(corr) && required(ready.ready)?.slots == Some(1))?;
        Ok(ex)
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
            ..Default::default()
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
                reconcile: j["reconcile"].as_bool(),
                cancel_policy: Some("WAIT".into()),
                ..Default::default()
            });
        }
        self.send(env).await?;
        let result = self.read().await?;
        check(result.correlation_id.as_ref() == Some(&corr))?;
        let (mut returned, success, failure, other) = if wf {
            let mut c = required(result.workflow_completion)?;
            check(
                c.base_revision == j["base"].as_u64()
                    && c.commands.len() == usize::from(c.waiting.is_some()),
            )?;
            let other = if let Some(cmd) = c.commands.pop() {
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
        if let Some(p) = success {
            return Ok(json!({"success":unpack(p,&schema)?}));
        }
        if let Some(f) = failure {
            return Ok(
                json!({"failure":required(f.code)?,"retryable":f.retryable.unwrap_or_default()}),
            );
        }
        check(!other.is_null())?;
        Ok(other)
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
        check(self.read().await?.drained.is_some())?;
        check(self.child.wait().await?.success())
    }
}

pub async fn probe() -> Result<()> {
    let cat: Value = serde_json::from_reader(std::io::stdin())?;
    let init = json!({"session":"00000000-0000-4000-8000-000000000001","workflow":"00000000-0000-4000-8000-000000000002","async_io":"00000000-0000-4000-8000-000000000003","catalog":cat});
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
