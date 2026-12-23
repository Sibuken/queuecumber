//! Only the journal owns revision history. The business database owns qc_starts.
use crate::pool::Pool;
use refinery::Migration;
use refinery_core::traits::r#async::{AsyncMigrate, AsyncQuery, AsyncTransaction};
use serde_json::Value;
use std::io::{Error, Result};
use time::{OffsetDateTime, format_description::well_known::Rfc3339};
use tokio_postgres::Transaction;

refinery::embed_migrations!("migrations");

// Refinery's standard Client adapter commits each batch itself. Here the
// caller owns one transaction spanning schema, revision log and registration.
struct Install<'a>(&'a Transaction<'a>);

impl AsyncTransaction for Install<'_> {
    type Error = Error;

    async fn execute<'a, T: Iterator<Item = &'a str> + Send + 'a>(
        &'a mut self,
        queries: T,
    ) -> Result<usize> {
        let mut count = 0;
        for sql in queries {
            self.0.batch_execute(sql).await.map_err(Error::other)?;
            count += 1;
        }
        Ok(count)
    }
}

impl AsyncQuery<Vec<Migration>> for Install<'_> {
    async fn query<'a>(&'a mut self, sql: &'a str) -> Result<Vec<Migration>> {
        self.0
            .query(sql, &[])
            .await
            .map_err(Error::other)?
            .into_iter()
            .map(|r| {
                let at = OffsetDateTime::parse(r.try_get(2).map_err(Error::other)?, &Rfc3339)
                    .map_err(Error::other)?;
                let checksum: &str = r.try_get(3).map_err(Error::other)?;
                Ok(Migration::applied(
                    r.try_get(0).map_err(Error::other)?,
                    r.try_get(1).map_err(Error::other)?,
                    at,
                    checksum.parse().map_err(Error::other)?,
                ))
            })
            .collect()
    }
}
impl AsyncMigrate for Install<'_> {}

async fn lock(tx: &Transaction<'_>) -> Result<()> {
    tx.batch_execute(
        "SET LOCAL lock_timeout='30s'; SELECT pg_catalog.pg_advisory_xact_lock(17439001)",
    )
    .await
    .map_err(Error::other)
}

pub async fn journal(dsn: String, catalog: Option<&Value>) -> Result<()> {
    let pool = Pool::new(dsn.into(), 1).named("qc-migrate");
    let mut conn = pool.get().await?;
    let tx = conn.transaction().await.map_err(Error::other)?;
    lock(&tx).await?;
    if tx
        .query_opt(
            "select 1 from pg_catalog.pg_tables where tablename='qc_starts' limit 1",
            &[],
        )
        .await
        .map_err(Error::other)?
        .is_some()
    {
        return Err(Error::other(
            "refusing to install a journal in the business outbox database",
        ));
    }
    tx.batch_execute(
        "CREATE SCHEMA IF NOT EXISTS queuecumber; SET LOCAL search_path=queuecumber,pg_catalog",
    )
    .await
    .map_err(Error::other)?;
    let mut runner = migrations::runner().set_grouped(true);
    runner.set_migration_table_name("queuecumber.schema_migrations");
    runner
        .run_async(&mut Install(&tx))
        .await
        .map_err(Error::other)?;
    let version = tx
        .query_one("select version from schema_version", &[])
        .await
        .map_err(Error::other)?;
    if version.try_get::<_, i32>(0).map_err(Error::other)? != 1 {
        return Err(Error::other("unsupported schema"));
    }
    crate::log_policy::configure(&tx).await?;
    if let Some(app) = catalog {
        publish(&tx, app).await?;
    }
    tx.commit().await.map_err(Error::other)
}

async fn publish(tx: &Transaction<'_>, app: &Value) -> Result<()> {
    let invalid = || Error::other("invalid application catalog");
    let handlers = app["handlers"].as_object().ok_or_else(invalid)?;
    let rates = app["rates"].as_object().ok_or_else(invalid)?;
    let schedules = app["schedules"].as_array().ok_or_else(invalid)?;
    let build = app["build"].as_str().ok_or_else(invalid)?;
    for (name, handler) in handlers {
        let reg = handler["registration"].as_str().ok_or_else(invalid)?;
        let def = handler
            .get("definition")
            .filter(|d| d.is_object())
            .ok_or_else(invalid)?;
        tx.execute(
            "insert into catalog(name,definition,registration_id) values($1,$2,$3)
                    on conflict do nothing",
            &[name, def, &reg],
        )
        .await
        .map_err(Error::other)?;
        if tx
            .query_opt(
                "select 1 from catalog where name=$1 and definition=$2 and registration_id=$3",
                &[name, def, &reg],
            )
            .await
            .map_err(Error::other)?
            .is_none()
        {
            return Err(Error::other("registration conflict"));
        }
    }
    for (name, rate) in rates {
        tx.execute(
            "insert into rate_policies(policy,rate,burst)
                    values($1,($2::jsonb->>'rate')::numeric,($2->>'burst')::integer)
                    on conflict do nothing",
            &[name, rate],
        )
        .await
        .map_err(Error::other)?;
        if tx
            .query_opt(
                "select 1 from rate_policies where policy=$1
            and rate=($2::jsonb->>'rate')::numeric and burst=($2->>'burst')::integer",
                &[name, rate],
            )
            .await
            .map_err(Error::other)?
            .is_none()
        {
            return Err(Error::other("rate conflict"));
        }
    }
    for definition in schedules {
        tx.query_one("select publish_schedule($1,$2)", &[definition, &build])
            .await
            .map_err(Error::other)?;
    }
    Ok(())
}

pub async fn outbox(dsn: String) -> Result<()> {
    let pool = Pool::new(dsn.into(), 1).named("qc-outbox-migrate");
    let mut conn = pool.get().await?;
    let tx = conn.transaction().await.map_err(Error::other)?;
    lock(&tx).await?;
    if tx
        .query_opt(
            "select 1 from pg_catalog.pg_namespace where nspname='queuecumber'",
            &[],
        )
        .await
        .map_err(Error::other)?
        .is_some()
    {
        return Err(Error::other(
            "refusing to install qc_starts in a journal database",
        ));
    }
    tx.batch_execute(include_str!("../sql/outbox.sql"))
        .await
        .map_err(Error::other)?;
    tx.batch_execute(
        "select namespace,tenant,workflow,request_key,request,created,
        deadline,due,attempts,accepted,review,last_error from qc_starts limit 0",
    )
    .await
    .map_err(Error::other)?;
    tx.commit().await.map_err(Error::other)
}
