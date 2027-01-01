//! Dedicated bounded control and dispatch pools isolate broker pressure from executor renewals.
use crate::pool::Pool;
use async_trait::async_trait;
use queuecumber_core::sources::SubscriptionStore;
use serde_json::Value;
use std::{
    io::{Error, Result},
    sync::{Arc, Mutex},
    time::{Duration, Instant},
};
use tokio::sync::watch;
use tokio_postgres::types::Type;

pub(crate) struct Store {
    pub changed: watch::Sender<u64>,
    hint: Mutex<(Instant, String)>,
    pub(crate) control: Pool,
    pub(crate) dispatch: Pool,
}
impl Store {
    pub fn new(dsn: Arc<str>) -> Self {
        Self {
            changed: watch::channel(0).0,
            hint: Mutex::new((Instant::now(), String::new())),
            // Keep lease checks independent of delivery transactions, including
            // when a journal lock blocks all dispatch slots.
            control: Pool::new(dsn.clone(), 1).named("qc-sub-control"),
            dispatch: Pool::new(dsn, 4).named("qc-sub-dispatch"),
        }
    }
    pub fn due(&self) -> bool {
        self.hint.lock().unwrap().0 <= Instant::now()
    }
    pub fn hint(&self, value: String, awaiting: u64) {
        let mut hint = self.hint.lock().unwrap();
        hint.0 = Instant::now() + Duration::from_secs(1);
        let revised = hint.1 != value;
        hint.1 = value;
        self.changed.send_if_modified(|previous| {
            let changed = revised || *previous != awaiting;
            *previous = awaiting;
            changed
        });
    }
}
#[async_trait]
impl SubscriptionStore for Store {
    fn changes(&self) -> watch::Receiver<u64> {
        self.changed.subscribe()
    }
    async fn control(&self, op: &str, request: &Value) -> Result<Value> {
        let c = self.control.get().await?;
        if op == "probe" {
            let row = c
                .query_one(
                    "select coalesce(has_function_privilege(
                to_regprocedure('queuecumber.subscription_worker(text,jsonb)'), 'execute')
                and has_function_privilege(to_regprocedure('queuecumber.subscription_snapshot()'),
                'execute'),false)",
                    &[],
                )
                .await
                .map_err(Error::other)?;
            c.recycle();
            return Ok(Value::Bool(row.get(0)));
        }
        let rows = c
            .query_typed(
                "select queuecumber.subscription_worker($1,$2)",
                &[(&op, Type::TEXT), (request, Type::JSONB)],
            )
            .await
            .map_err(|_| Error::other("subscription control unavailable"))?;
        let response: Value = rows[0].get(0);
        c.recycle();
        if op == "renew" {
            self.dispatch.trim_idle(Duration::from_secs(15));
        } else if op == "claim"
            && request["known"].as_array().is_some_and(Vec::is_empty)
            && response.as_array().is_some_and(Vec::is_empty)
        {
            self.control.close_idle();
            self.dispatch.close_idle();
        }
        Ok(response)
    }
    async fn dispatch(&self, token: &Value, message: &Value) -> Result<Value> {
        let mut c = self.dispatch.get().await?;
        let tx = c.transaction().await.map_err(Error::other)?;
        // tokio-postgres sends queries in first-poll order. Pipeline the
        // transaction-local timeouts ahead of dispatch on the same connection.
        let params: &[(&(dyn tokio_postgres::types::ToSql + Sync), Type)] =
            &[(token, Type::JSONB), (message, Type::JSONB)];
        let (_, row) = tokio::try_join!(
            biased;
            tx.batch_execute("set local lock_timeout='500ms'; set local statement_timeout='2s'"),
            tx.query_typed_one("select queuecumber.subscription_dispatch($1,$2)", params),
        )
        .map_err(|_| Error::other("subscription delivery unavailable"))?;
        tx.commit()
            .await
            .map_err(|_| Error::other("subscription delivery unknown"))?;
        c.recycle();
        Ok(row.get(0))
    }
}
