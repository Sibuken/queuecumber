//! Dedicated bounded control and dispatch pools isolate broker pressure from executor renewals.
use crate::pool::Pool;
use async_trait::async_trait;
use queuecumber_core::sources::{
    DispatchError, DispatchOutcome, EventAction, OwnershipToken, Rejection,
    SubscriptionCapabilities, SubscriptionStore,
};
use serde_json::Value;
use std::{
    io::{Error, Result},
    sync::{Arc, Mutex},
    time::{Duration, Instant},
};
use tokio::sync::watch;
use tokio_postgres::types::{Json, Type};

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
    async fn capabilities(&self) -> Result<SubscriptionCapabilities> {
        let c = self.control.get().await?;
        let row = c.query_one(
            "select coalesce(has_function_privilege(
                to_regprocedure('queuecumber.subscription_worker(text,jsonb)'), 'execute')
                and has_function_privilege(to_regprocedure('queuecumber.subscription_snapshot()'),
                'execute') and has_function_privilege(
                to_regprocedure('queuecumber.subscription_dispatch(jsonb,jsonb)'), 'execute'),false), exists(
                  select from pg_catalog.pg_attribute where attrelid=to_regclass('queuecumber.subscription_catalog')
                  and attname='starts' and not attisdropped)", &[]).await.map_err(Error::other)?;
        c.recycle();
        let signals = row.get(0);
        Ok(SubscriptionCapabilities {
            signals,
            starts: signals && row.get(1),
        })
    }

    async fn control(&self, op: &str, request: &Value) -> Result<Value> {
        let c = self.control.get().await?;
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
    async fn dispatch(
        &self,
        owner: &OwnershipToken,
        action: &EventAction,
    ) -> std::result::Result<DispatchOutcome, DispatchError> {
        let mut c = self
            .dispatch
            .get()
            .await
            .map_err(|_| DispatchError::Unavailable)?;
        let tx = c
            .transaction()
            .await
            .map_err(|_| DispatchError::Unavailable)?;
        // Both statements share the connection and are polled in order.
        let params: &[(&(dyn tokio_postgres::types::ToSql + Sync), Type)] =
            &[(&Json(owner), Type::JSONB), (&Json(action), Type::JSONB)];
        let (_, row) = tokio::try_join!(
            biased;
            tx.batch_execute("set local lock_timeout='500ms'; set local statement_timeout='2s'"),
            tx.query_typed_one("select queuecumber.subscription_dispatch($1,$2)", params),
        )
        .map_err(|_| DispatchError::Unavailable)?;
        let outcome = receipt(
            action,
            row.try_get(0).map_err(|_| DispatchError::InvalidReceipt)?,
        )?;
        tx.commit()
            .await
            .map_err(|_| DispatchError::CommitUnknown)?;
        c.recycle();
        Ok(outcome)
    }
}

/// A signal sequence cannot acknowledge a start, or vice versa.
fn receipt(
    action: &EventAction,
    response: Value,
) -> std::result::Result<DispatchOutcome, DispatchError> {
    use DispatchOutcome::*;
    if let Some(reason) = response.as_str() {
        return Ok(match reason {
            "fenced" => Fenced,
            "conflict" => Rejected(Rejection::Conflict),
            "resource_conflict" => Rejected(Rejection::ResourceConflict),
            "scheduling_key" => Rejected(Rejection::SchedulingKey),
            "invalid" => Rejected(Rejection::Invalid),
            "denied" => Rejected(Rejection::Denied),
            "missing" => Rejected(Rejection::Missing),
            "ambiguous" => Rejected(Rejection::Ambiguous),
            "changed" => Rejected(Rejection::RunChanged),
            "unavailable" => Rejected(Rejection::Unavailable),
            _ => return Err(DispatchError::InvalidReceipt),
        });
    }
    match action {
        EventAction::Signal { .. } => response
            .as_i64()
            .filter(|seq| *seq > 0)
            .map(Signaled)
            .ok_or(DispatchError::InvalidReceipt),
        EventAction::Start { .. } => {
            let id = response["run_id"]
                .as_str()
                .and_then(|v| uuid::Uuid::parse_str(v).ok())
                .ok_or(DispatchError::InvalidReceipt)?;
            match response["outcome"].as_str() {
                Some("started") => Ok(Started(id)),
                Some("duplicate") => Ok(Duplicate(id)),
                _ => Err(DispatchError::InvalidReceipt),
            }
        }
    }
}

/// Use a dedicated operator login. This connection never belongs to a worker.
pub async fn policy_command(
    dsn: String,
    replicas: &[String],
    policy: Option<Value>,
) -> Result<Value> {
    let pool = Pool::new(dsn.into(), 1).named("qc-policy-operator");
    let client = pool.get().await?;
    let result = match policy {
        Some(doc) => {
            client
                .query_one(
                    "select queuecumber.subscription_policy_request($1,$2)",
                    &[&replicas, &doc],
                )
                .await
        }
        None => {
            client
                .query_one(
                    "select queuecumber.subscription_policy_status($1)",
                    &[&replicas],
                )
                .await
        }
    };
    result
        .map(|row| row.get(0))
        .map_err(|_| Error::other("policy command unavailable"))
}

#[cfg(test)]
mod tests {
    use super::*;
    use queuecumber_core::sources::SignalTarget;
    use serde_json::json;
    use uuid::Uuid;

    #[test]
    fn es03_only_accept_receipts_for_the_requested_action() {
        let start = EventAction::Start {
            workflow: "inventory".into(),
            event_id: "one".into(),
            schema_id: "item".into(),
            input: json!(42),
        };
        let id = Uuid::new_v4();
        let signal = EventAction::Signal {
            target: SignalTarget::Run { run_id: id },
            signal_id: "two".into(),
            schema_id: "item".into(),
            payload: json!(42),
        };
        let ack = json!({"outcome":"started","run_id":id});
        assert_eq!(
            receipt(&start, ack.clone()),
            Ok(DispatchOutcome::Started(id))
        );
        assert_eq!(receipt(&signal, json!(2)), Ok(DispatchOutcome::Signaled(2)));
        for value in [json!(2), json!({"outcome":"duplicate"}), json!("started")] {
            assert_eq!(receipt(&start, value), Err(DispatchError::InvalidReceipt));
        }
        for value in [ack, json!(0), json!(-1), Value::Null] {
            assert_eq!(receipt(&signal, value), Err(DispatchError::InvalidReceipt));
        }
    }
}
