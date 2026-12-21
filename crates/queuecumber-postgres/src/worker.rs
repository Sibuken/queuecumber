use crate::{pool::Pool, tls::Tls};
use async_trait::async_trait;
use queuecumber_core::journal::*;
use serde_json::Value;
use serde_json::json;
use std::{
    future::poll_fn,
    io::{Error, ErrorKind, Result},
    sync::Arc,
    time::Duration,
};
use tokio::{sync::watch, time::sleep};
use tokio_postgres::{AsyncMessage, types::Type};

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Command {
    Claim,
    Finish,
    Renew,
    Permit,
    CancelRequested,
    Tick,
    Delay,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Control {
    Register,
    Pulse,
    Drain,
    Drained,
}

pub struct Postgres {
    pub(crate) logs: Pool,
    scheduler: Pool,
    renewals: Pool,
    tasks: Pool,
    listener: String,
    fault: fn(&str) -> bool,
}

impl Postgres {
    /// Two connections are reserved for the scheduler and lease renewals.
    /// LISTEN needs a separate persistent session outside the transaction pool.
    pub fn new(
        dsn: String,
        listener: String,
        size: usize,
        fault: fn(&str) -> bool,
    ) -> Result<Self> {
        if !(3..=128).contains(&size) {
            return Err(Error::other("QUEUECUMBER_DB_POOL_SIZE must be 3..128"));
        }
        let dsn: Arc<str> = dsn.into();
        Ok(Self {
            scheduler: Pool::new(dsn.clone(), 1),
            renewals: Pool::new(dsn.clone(), 1),
            tasks: Pool::new(dsn, size - 2),
            logs: Pool::new(listener.clone().into(), 1),
            listener,
            fault,
        })
    }

    fn route(&self, op: Command) -> (&Pool, &'static str) {
        match op {
            Command::Claim => (&self.scheduler, "claim"),
            Command::Tick => (&self.scheduler, "tick"),
            Command::Delay => (&self.scheduler, "delay"),
            Command::Renew => (&self.renewals, "renew"),
            Command::Finish => (&self.tasks, "finish"),
            Command::Permit => (&self.tasks, "permit"),
            Command::CancelRequested => (&self.tasks, "cancel_requested"),
        }
    }
}

fn retry(op: Command, closed: bool, sqlstate: Option<&str>) -> bool {
    op != Command::Claim && (closed || matches!(sqlstate, Some("40001" | "40P01")))
}

impl Postgres {
    async fn control(&self, op: Control, request: &Value) -> Result<Value> {
        let op = match op {
            Control::Register => "register",
            Control::Pulse => "pulse",
            Control::Drain => "drain",
            Control::Drained => "drained",
        };
        let c = self.scheduler.get().await?;
        let rows = c
            .query_typed(
                "select queuecumber.runtime($1,$2)",
                &[(&op, Type::TEXT), (request, Type::JSONB)],
            )
            .await
            .map_err(Error::other)?;
        c.recycle();
        Ok(rows[0].get(0))
    }
    async fn apply(&self, op: Command, request: &Value) -> Result<Value> {
        let (pool, name) = self.route(op);
        // Keep unnamed statements compatible with PgBouncer transaction mode.
        for attempt in 0..4 {
            let c = pool.get().await?;
            match c
                .query_typed(
                    "select queuecumber.apply($1,$2)",
                    &[(&name, Type::TEXT), (request, Type::JSONB)],
                )
                .await
            {
                Ok(rows) => {
                    c.recycle();
                    return Ok(rows[0].get::<_, Option<Value>>(0).unwrap_or_default());
                }
                Err(e) if attempt < 3 && retry(op, e.is_closed(), e.code().map(|c| c.code())) => {
                    drop(c);
                    sleep(Duration::from_millis(50 << attempt)).await;
                }
                Err(e) => return Err(Error::other(e)),
            }
        }
        unreachable!()
    }
}

#[async_trait]
impl Journal for Postgres {
    fn lease_policy(&self) -> LeasePolicy {
        // Matches claim() and renew in V1__journal.sql.
        LeasePolicy {
            duration: Duration::from_secs(30),
            renew_after: Duration::from_secs(5),
        }
    }
    async fn init(&self) -> Result<Session> {
        let c = self.scheduler.get().await?;
        let sql = "select jsonb_build_object(
                    'session',gen_random_uuid(),
                    'catalog',(select jsonb_object_agg(name,definition) from queuecumber.catalog))
                   from queuecumber.schema_version where version=1
                   and to_regprocedure('queuecumber.runtime(text,jsonb)') is not null";
        let rows = c.query_typed(sql, &[]).await.map_err(|e| {
            if e.as_db_error().is_some() {
                Error::new(
                    ErrorKind::InvalidData,
                    "cannot access workflow schema or catalog",
                )
            } else {
                Error::other(e)
            }
        })?;
        if rows.len() != 1 {
            return Err(Error::new(ErrorKind::InvalidData, "unsupported schema"));
        }
        c.recycle();
        serde_json::from_value(rows[0].get(0)).map_err(|e| Error::new(ErrorKind::InvalidData, e))
    }
    async fn demand(&self, queue: &str, pool: &str, build: &str) -> Result<bool> {
        let c = self.tasks.get().await?;
        let rows = c
            .query_typed(
                "select build<>$3 or queuecumber.wake_demand($1,$2)>0 from queuecumber.deployments
             where namespace='cloud' and worker_group='cloud'",
                &[
                    (&queue, Type::TEXT),
                    (&pool, Type::TEXT),
                    (&build, Type::TEXT),
                ],
            )
            .await
            .map_err(Error::other)?;
        c.recycle();
        rows.first()
            .map(|r| r.get(0))
            .ok_or_else(|| Error::other("missing deployment"))
    }
    async fn register(&self, worker: &WorkerInfo) -> Result<Admission> {
        Ok(serde_json::from_value(
            self.control(Control::Register, &json!(worker)).await?,
        )?)
    }
    async fn pulse(&self, worker: &WorkerInfo) -> Result<Admission> {
        Ok(serde_json::from_value(
            self.control(Control::Pulse, &json!(worker)).await?,
        )?)
    }
    async fn drain(&self, session: &str, generation: u64) -> Result<()> {
        self.control(
            Control::Drain,
            &json!({"session":session,"generation":generation}),
        )
        .await?;
        Ok(())
    }
    async fn drained(&self, session: &str) -> Result<bool> {
        Ok(serde_json::from_value(
            self.control(Control::Drained, &json!({"session":session}))
                .await?,
        )?)
    }
    async fn claim(&self, session: &str, pool: &str) -> Result<Option<Claim>> {
        let row = self
            .apply(Command::Claim, &json!({"session":session,"pool":pool}))
            .await?;
        Ok(serde_json::from_value(row)?)
    }
    async fn finish(&self, owner: &Owner, base: u64, outcome: &Value) -> Result<Ack> {
        let msg = json!({"session":owner.session,"token":owner.token,"base":base,"out":outcome});
        Ok(serde_json::from_value(
            self.apply(Command::Finish, &msg).await?,
        )?)
    }
    async fn renew(&self, owner: &Owner) -> Result<bool> {
        Ok(serde_json::from_value(
            self.apply(Command::Renew, &json!(owner)).await?,
        )?)
    }
    async fn cancel_requested(&self, owner: &Owner) -> Result<bool> {
        Ok(serde_json::from_value(
            self.apply(Command::CancelRequested, &json!(owner)).await?,
        )?)
    }
    async fn permit(
        &self,
        owner: &Owner,
        correlation: &str,
        policy: &str,
        key: &str,
    ) -> Result<Permit> {
        let msg = json!({"session":owner.session,"token":owner.token,"correlation":correlation,"policy":policy,"key":key});
        let delay: i64 = serde_json::from_value(self.apply(Command::Permit, &msg).await?)?;
        Ok(match u64::try_from(delay) {
            Err(_) => Permit::Denied,
            Ok(0) => Permit::Granted,
            Ok(ms) => Permit::RetryAfter(Duration::from_millis(ms)),
        })
    }
    async fn tick(&self) -> Result<()> {
        self.apply(Command::Tick, &Value::Null).await?;
        Ok(())
    }
    async fn delay(&self, session: &str, free: &[String]) -> Result<Duration> {
        let value = self
            .apply(Command::Delay, &json!({"session":session,"free":free}))
            .await?;
        Ok(Duration::from_millis(serde_json::from_value(value)?))
    }
    async fn monitor(&self, snapshot: watch::Sender<String>) {
        let dsn = &self.listener;
        let Ok(mut config) = dsn.parse::<tokio_postgres::Config>() else {
            return;
        };
        config.application_name("qc-metrics");
        let mut timer = tokio::time::interval(Duration::from_secs(2));
        timer.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
        loop {
            timer.tick().await;
            let Ok((db, conn)) = config.connect(Tls).await else {
                continue;
            };
            tokio::spawn(conn);
            if db
                .batch_execute("set statement_timeout=1500")
                .await
                .is_err()
            {
                continue;
            }
            let mut cycles = 0;
            loop {
                let Ok(row) = db.query_one("select queuecumber.monitoring()", &[]).await else {
                    break;
                };
                let data: serde_json::Value = row.get(0);
                if let Some(fields) = data.as_object() {
                    let metrics = fields
                        .iter()
                        .map(|(key, value)| format!("queuecumber_{key} {value}\n"))
                        .collect::<String>();
                    snapshot.send_replace(metrics);
                }
                if cycles == 0 {
                    let _ = db
                        .execute("select queuecumber.cleanup(now(),32)", &[])
                        .await;
                }
                cycles = (cycles + 1) % 30;
                timer.tick().await;
            }
        }
    }
    async fn listen(&self, tx: watch::Sender<bool>) -> Result<()> {
        loop {
            if !(self.fault)("disconnect") {
                let _ = subscribe(&self.listener, Topic::Ready, |initial| {
                    if initial || !(self.fault)("suppress") {
                        println!("{}", if initial { "subscribed" } else { "notified" });
                        tx.send_replace(true);
                    }
                })
                .await;
            }
            sleep(Duration::from_millis(200)).await;
        }
    }
}

pub enum Topic {
    Ready,
    Changes,
}
pub async fn subscribe(dsn: &str, topic: Topic, mut notify: impl FnMut(bool)) -> Result<()> {
    let (client, mut conn) = tokio_postgres::connect(dsn, Tls)
        .await
        .map_err(|_| Error::other("listener connection failed"))?;
    let sql = match topic {
        Topic::Ready => "LISTEN queuecumber_ready",
        Topic::Changes => "LISTEN qc_changes",
    };
    let mut subscribe = Box::pin(client.batch_execute(sql));
    let mut active = false;
    loop {
        tokio::select! {
            result=&mut subscribe,if !active=>{
                result.map_err(Error::other)?;
                active=true;
                notify(true);
            }
            event=poll_fn(|cx|conn.poll_message(cx))=>match event{
                Some(Ok(AsyncMessage::Notification(_))) if active=>notify(false),
                Some(Ok(_))=>{},
                _=>return Err(Error::other("listener disconnected"))
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn reservations_and_replay_policy() {
        let db = Postgres::new("".into(), "".into(), 3, |_| false).unwrap();
        assert!(Postgres::new("".into(), "".into(), 2, |_| false).is_err());
        assert!(!std::ptr::eq(
            db.route(Command::Renew).0,
            db.route(Command::Finish).0
        ));
        assert!(!std::ptr::eq(
            db.route(Command::Renew).0,
            db.route(Command::Claim).0
        ));
        assert!(!retry(Command::Claim, true, Some("40001")));
        assert!(retry(Command::Finish, true, None));
        assert!(retry(Command::Renew, false, Some("40P01")));
        assert!(!retry(Command::Permit, false, Some("23503")));
    }
}
