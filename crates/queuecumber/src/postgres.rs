use crate::runtime::fault;
use serde_json::Value;
use std::{
    env,
    future::poll_fn,
    io::{Error, Result},
    time::Duration,
};
use tokio::{
    sync::watch,
    time::{sleep, timeout},
};
use tokio_postgres::{AsyncMessage, Client, NoTls, types::Type};

fn dsn(key: &str) -> Result<String> {
    env::var(key).map_err(|_| Error::other(key))
}

pub struct Db(Client);
impl Db {
    pub async fn new() -> Result<Self> {
        let (client, connection) = timeout(
            Duration::from_secs(5),
            tokio_postgres::connect(&dsn("QUEUECUMBER_DSN")?, NoTls),
        )
        .await?
        .map_err(Error::other)?;
        tokio::spawn(async move {
            let _ = connection.await;
        });
        Ok(Self(client))
    }
    pub async fn demand(&self, queue: &str, pool: &str, build: &str) -> Result<bool> {
        // Standby builds must warm every route before the activation barrier.
        self.0.query_typed("select build<>$3 or queuecumber.wake_demand($1,$2)>0 from queuecumber.deployments where namespace='cloud' and worker_group='cloud'",
        &[(&queue,Type::TEXT),(&pool,Type::TEXT),(&build,Type::TEXT)]).await.map_err(Error::other)?.first().map(|r|r.get(0)).ok_or_else(||Error::other("missing deployment"))
    }
    pub async fn init(&self) -> Result<Value> {
        let sql = "select jsonb_build_object(
                    'session',gen_random_uuid(),
                    'catalog',(select jsonb_object_agg(name,definition) from queuecumber.catalog))
                   from queuecumber.schema_version where version=1
                   and to_regprocedure('queuecumber.runtime(text,jsonb)') is not null";
        let rows = self.0.query_typed(sql, &[]).await.map_err(Error::other)?;
        if rows.len() != 1 {
            return Err(Error::other("unsupported schema"));
        }
        Ok(rows[0].get(0))
    }
    pub async fn control(&self, op: &str, j: &Value) -> Result<Value> {
        let rows = self
            .0
            .query_typed(
                "select queuecumber.runtime($1,$2)",
                &[(&op, Type::TEXT), (j, Type::JSONB)],
            )
            .await
            .map_err(Error::other)?;
        Ok(rows[0].get(0))
    }
    pub async fn call(&mut self, op: &str, j: &Value) -> Result<Value> {
        // Unnamed statements also work through transaction-mode PgBouncer.
        for attempt in 0..4 {
            let result = self
                .0
                .query_typed(
                    "select queuecumber.apply($1,$2)",
                    &[(&op, Type::TEXT), (j, Type::JSONB)],
                )
                .await;
            match result {
                Ok(rows) => return Ok(rows[0].get::<_, Option<Value>>(0).unwrap_or_default()),
                Err(e)
                    if attempt < 3
                        && op != "claim"
                        && op != "register"
                        && (e.is_closed()
                            || matches!(e.code().map(|x| x.code()), Some("40P01" | "40001"))) =>
                {
                    sleep(Duration::from_millis(50 << attempt)).await;
                    *self = Self::new().await?;
                }
                Err(e) => return Err(Error::other(e)),
            }
        }
        unreachable!()
    }
}

async fn subscription(tx: &watch::Sender<bool>) -> Result<()> {
    let (client, mut conn) = tokio_postgres::connect(&dsn("QUEUECUMBER_LISTEN_DSN")?, NoTls)
        .await
        .map_err(Error::other)?;
    let mut subscribe = Box::pin(client.batch_execute("LISTEN queuecumber_ready"));
    let mut active = false;
    loop {
        tokio::select! {
        result=&mut subscribe,if !active=>{
        result.map_err(Error::other)?;active=true;
        println!("subscribed");
        tx.send_replace(true);
        }
        event=poll_fn(|cx|conn.poll_message(cx))=>match event{
        Some(Ok(AsyncMessage::Notification(_))) if !fault("suppress")=>{println!("notified");tx.send_replace(true);},
        Some(Ok(_))=>{},
        _=>return Err(Error::other("listener disconnected"))
        }
        }
    }
}
pub async fn listen(tx: watch::Sender<bool>) -> Result<()> {
    loop {
        if !fault("disconnect") {
            let _ = subscription(&tx).await;
        }
        sleep(Duration::from_millis(200)).await;
    }
}
