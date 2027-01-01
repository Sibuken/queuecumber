use crate::{metrics::Histogram, owner_batch::Batch, pool::Pool, tls::Tls};
use async_trait::async_trait;
use queuecumber_core::journal::*;
use serde::{Serialize, de::DeserializeOwned};
use serde_json::Value;
use serde_json::json;
use std::{
    collections::BTreeMap,
    future::poll_fn,
    io::{Error, ErrorKind, Result},
    sync::{
        Arc,
        atomic::{AtomicBool, Ordering},
    },
    time::Duration,
};
use tokio::{sync::watch, time::sleep};
use tokio_postgres::{
    AsyncMessage,
    types::{Json, ToSql, Type},
};

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Command {
    Claim,
    Finish,
    Renew,
    Permit,
    CancelRequested,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Control {
    Scan,
    Drain,
    Drained,
}

#[derive(Debug, Serialize)]
struct Finish<'a> {
    session: &'a str,
    token: &'a Token,
    base: u64,
    out: &'a Value,
}

pub struct Postgres {
    pub(crate) sql: BTreeMap<&'static str, Histogram>,
    pub(crate) logs: Pool,
    pub(crate) stores_logs: AtomicBool,
    scheduler: Pool,
    renewals: Pool,
    tasks: Pool,
    renew_batch: Batch,
    cancel_batch: Batch,
    listener: String,
    dsn: Arc<str>,
    sources: std::sync::OnceLock<Arc<crate::subscriptions::Store>>,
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
            sql: [
                "init",
                "demand",
                "scan",
                "drain",
                "drained",
                "claim_batch",
                "renew",
                "finish",
                "permit",
                "cancel_requested",
                "log_batch",
            ]
            .into_iter()
            .map(|name| (name, Histogram::default()))
            .collect(),
            scheduler: Pool::new(dsn.clone(), 1),
            renewals: Pool::new(dsn.clone(), 1),
            dsn: dsn.clone(),
            sources: Default::default(),
            tasks: Pool::new(dsn, size - 2),
            renew_batch: Batch::default(),
            cancel_batch: Batch::default(),
            stores_logs: AtomicBool::new(true),
            logs: Pool::new(listener.clone().into(), 1),
            listener,
            fault,
        })
    }

    fn route(&self, op: Command) -> (&Pool, &'static str) {
        match op {
            Command::Claim => (&self.scheduler, "claim_batch"),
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
            Control::Scan => "scan",
            Control::Drain => "drain",
            Control::Drained => "drained",
        };
        let c = self.scheduler.get().await?;
        let timer = self.sql[op].timer();
        let registering = op == "scan" && request["register"] == true;
        let hints = self
            .sources
            .get()
            .filter(|s| op == "scan" && !registering && s.due());
        let sql = if registering {
            // The first scan can commit just before cancellation or a lost
            // response. Resume exactly this process's session with a pulse.
            // A different node, queue or build must still fail a duplicate ID.
            "select queuecumber.runtime($1, jsonb_set($2,'{register}',to_jsonb(not exists(
                select from queuecumber.worker_sessions
                where id=($2->>'session')::uuid and node=$2->>'node'
                  and build=$2->>'build' and queue=$2->>'queue'
            ))))"
        } else if hints.is_some() {
            "select queuecumber.runtime($1,$2), revision, awaiting_owner
             from queuecumber.subscription_snapshot()"
        } else {
            "select queuecumber.runtime($1,$2)"
        };
        let rows = c
            .query_typed(sql, &[(&op, Type::TEXT), (request, Type::JSONB)])
            .await
            .map_err(Error::other)?;
        drop(timer);
        c.recycle();
        if let Some(store) = hints {
            store.hint(rows[0].get(1), rows[0].get::<_, i64>(2) as u64);
        }
        Ok(rows[0].get(0))
    }
    async fn apply<T: DeserializeOwned>(
        &self,
        op: Command,
        request: &(dyn ToSql + Sync),
    ) -> Result<T> {
        let (pool, name) = self.route(op);
        // Keep per-attempt fencing and database-time checks in apply. Only
        // combine the round trips, never infer success from the batch size.
        let statement = match op {
            Command::Renew | Command::CancelRequested => {
                "select jsonb_agg(case when item='null'::jsonb then 'false'::jsonb
                    else queuecumber.apply($1,item) end order by pos)
                 from jsonb_array_elements($2) with ordinality as batch(item,pos)"
            }
            _ => "select queuecumber.apply($1,$2)",
        };
        // Keep unnamed statements compatible with PgBouncer transaction mode.
        for attempt in 0..4 {
            let c = pool.get().await?;
            let timer = self.sql[name].timer();
            let response = c
                .query_typed(statement, &[(&name, Type::TEXT), (request, Type::JSONB)])
                .await;
            drop(timer);
            match response {
                Ok(rows) => {
                    c.recycle();
                    // Decode JSONB directly into the response type, including large histories.
                    let Json(value) = rows[0].try_get(0).map_err(Error::other)?;
                    return Ok(value);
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
    fn subscriptions(&self) -> Option<Arc<dyn queuecumber_core::sources::SubscriptionStore>> {
        Some(
            self.sources
                .get_or_init(|| Arc::new(crate::subscriptions::Store::new(self.dsn.clone())))
                .clone(),
        )
    }
    fn local_metrics(&self, out: &mut String) {
        let mut pools = vec![
            ("scheduler", &self.scheduler),
            ("renewals", &self.renewals),
            ("tasks", &self.tasks),
            ("logs", &self.logs),
        ];
        if let Some(sources) = self.sources.get() {
            pools.extend([
                ("subscription_control", &sources.control),
                ("subscription_dispatch", &sources.dispatch),
            ]);
        }
        Pool::metrics(out, &pools);
        out.push_str("# TYPE queuecumber_postgres_sql_seconds histogram\n");
        for (name, histogram) in &self.sql {
            histogram.render(out, "queuecumber_postgres_sql_seconds", "operation", name);
        }
    }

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
                    'catalog',(select jsonb_object_agg(name,definition) from queuecumber.catalog)),
                   (select log_max_bytes>0 from queuecumber.retention)
                   from queuecumber.schema_version where version=1
                   and to_regprocedure('queuecumber.runtime(text,jsonb)') is not null";
        let timer = self.sql["init"].timer();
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
        drop(timer);
        if rows.len() != 1 {
            return Err(Error::new(ErrorKind::InvalidData, "unsupported schema"));
        }
        c.recycle();
        self.stores_logs.store(rows[0].get(1), Ordering::Relaxed);
        serde_json::from_value(rows[0].get(0)).map_err(|e| Error::new(ErrorKind::InvalidData, e))
    }
    async fn demand(&self, queue: &str, pool: &str, build: &str) -> Result<bool> {
        let c = self.tasks.get().await?;
        let timer = self.sql["demand"].timer();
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
        drop(timer);
        c.recycle();
        rows.first()
            .map(|r| r.get(0))
            .ok_or_else(|| Error::other("missing deployment"))
    }
    async fn scan(&self, worker: &WorkerInfo, register: bool, free: &[String]) -> Result<Scan> {
        let mut request = json!(worker);
        request["free"] = json!(free);
        request["register"] = register.into();
        let response = self.control(Control::Scan, &request).await?;
        if register && (self.fault)("registration_response") {
            eprintln!("registration barrier");
            while (self.fault)("registration_response") {
                sleep(Duration::from_millis(10)).await;
            }
        }
        Ok(serde_json::from_value(response)?)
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
    async fn claim(&self, session: &str, pool: &str, capacity: usize) -> Result<Vec<Claim>> {
        self.apply(
            Command::Claim,
            &json!({"session":session,"pool":pool,"capacity":capacity}),
        )
        .await
    }
    async fn finish(&self, owner: &Owner, base: u64, outcome: &Value) -> Result<Ack> {
        let msg = Finish {
            session: &owner.session,
            token: &owner.token,
            base,
            out: outcome,
        };
        self.apply(Command::Finish, &Json(msg)).await
    }
    async fn renew(&self, owner: &Owner) -> Result<bool> {
        self.renew_batch
            .check(owner, Duration::from_millis(10), async |items| {
                self.apply(Command::Renew, &Json(items)).await
            })
            .await
    }
    async fn cancel_requested(&self, owner: &Owner) -> Result<bool> {
        self.cancel_batch
            .check(owner, Duration::from_millis(3), async |items| {
                self.apply(Command::CancelRequested, &Json(items)).await
            })
            .await
    }
    async fn permit(
        &self,
        owner: &Owner,
        correlation: &str,
        policy: &str,
        key: &str,
    ) -> Result<Permit> {
        let msg = json!({"session":owner.session,"token":owner.token,"correlation":correlation,"policy":policy,"key":key});
        let delay: i64 = self.apply(Command::Permit, &msg).await?;
        Ok(match u64::try_from(delay) {
            Err(_) => Permit::Denied,
            Ok(0) => Permit::Granted,
            Ok(ms) => Permit::RetryAfter(Duration::from_millis(ms)),
        })
    }
    async fn maintain(&self, session: &str, snapshot: watch::Sender<String>) {
        crate::coordinator::run(&self.listener, session, snapshot).await
    }
    async fn listen(&self, session: &str, tx: watch::Sender<bool>) -> Result<()> {
        let id = uuid::Uuid::parse_str(session).map_err(Error::other)?;
        loop {
            if !(self.fault)("disconnect") {
                let sources = self.sources.get();
                let _ = listen_topics(
                    &self.listener,
                    Topic::Ready(id),
                    sources.is_some(),
                    |initial, source| {
                        if (initial || source)
                            && (initial || !(self.fault)("suppress"))
                            && let Some(s) = sources
                        {
                            s.changed.send_modify(|_| {});
                        }
                        if source {
                            return;
                        }
                        if initial || !(self.fault)("suppress") {
                            println!("{}", if initial { "subscribed" } else { "notified" });
                            tx.send_replace(true);
                        }
                    },
                )
                .await;
            }
            sleep(Duration::from_millis(200)).await;
        }
    }
}

pub enum Topic {
    Ready(uuid::Uuid),
    Changes,
}
pub async fn subscribe(dsn: &str, topic: Topic, mut notify: impl FnMut(bool)) -> Result<()> {
    listen_topics(dsn, topic, false, |initial, _| notify(initial)).await
}
async fn listen_topics(
    dsn: &str,
    topic: Topic,
    sources: bool,
    mut notify: impl FnMut(bool, bool),
) -> Result<()> {
    let (client, mut conn) = tokio_postgres::connect(dsn, Tls)
        .await
        .map_err(|_| Error::other("listener connection failed"))?;
    let mut sql = match topic {
        Topic::Ready(id) => format!("LISTEN qc_{}; LISTEN queuecumber_ready", id.simple()),
        Topic::Changes => "LISTEN qc_changes".to_string(),
    };
    if sources {
        sql.push_str("; LISTEN qc_subscriptions");
    }
    let mut subscribe = Box::pin(client.batch_execute(&sql));
    let mut active = false;
    loop {
        tokio::select! {
            result=&mut subscribe,if !active=>{
                result.map_err(Error::other)?;
                active=true;
                notify(true,false);
            }
            event=poll_fn(|cx|conn.poll_message(cx))=>match event{
                Some(Ok(AsyncMessage::Notification(n))) if active=>notify(false,n.channel()=="qc_subscriptions"),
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
    fn ac706_local_metrics_group_histograms_and_exclude_connection_strings() {
        let db = Postgres::new("secret".into(), "secret".into(), 8, |_| false).unwrap();
        let mut text = String::new();
        db.local_metrics(&mut text);
        assert!(!text.contains("secret"));
        assert!(text.contains("queuecumber_postgres_pool_capacity{pool=\"tasks\"} 6\n"));
        let waits = text
            .split_once("# TYPE queuecumber_postgres_pool_wait_seconds histogram\n")
            .unwrap()
            .1
            .split_once("# TYPE queuecumber_postgres_sql_seconds histogram\n")
            .unwrap()
            .0;
        assert!(
            waits
                .lines()
                .all(|l| l.starts_with("queuecumber_postgres_pool_wait_seconds_"))
        );
        assert_eq!(waits.matches("_count{").count(), 4);
        for op in [
            Command::Claim,
            Command::Renew,
            Command::Finish,
            Command::Permit,
            Command::CancelRequested,
        ] {
            assert!(db.sql.contains_key(db.route(op).1));
        }
    }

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
