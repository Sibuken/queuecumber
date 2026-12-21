//! Read a leased business intent, commit at the target, then fence the source
//! acknowledgement by attempt. No connection is held across remote delivery.
use crate::pool::Pool;
use async_trait::async_trait;
use queuecumber_core::{Delivery, StartTarget};
use serde_json::{Value, json};
use std::io::{Error, Result};
use tokio_postgres::types::Type;

pub struct Outbox(Pool);
pub struct Target(Pool);

pub struct Intent {
    pub request: Value,
    attempt: i64,
    review: bool,
}

impl Outbox {
    pub async fn open(dsn: String, size: usize) -> Result<Self> {
        let pool = Pool::new(dsn.into(), size);
        let c = pool.get().await?;
        if !c
            .query_typed(
                "select 1 from pg_namespace where nspname='queuecumber'",
                &[],
            )
            .await
            .map_err(Error::other)?
            .is_empty()
        {
            return Err(Error::other("expected a separate business database"));
        }
        c.recycle();
        Ok(Self(pool))
    }
    pub async fn status(&self) -> Result<Value> {
        let c = self.0.get().await?;
        let rows = c
            .query_typed(
                "select count(*) filter(where not review), count(*) filter(where review),
         coalesce(extract(epoch from now()-min(created) filter(where not review)),0)::float8
         from qc_starts where accepted is null",
                &[],
            )
            .await
            .map_err(Error::other)?;
        let r = &rows[0];
        let result = json!({"pending":r.get::<_,i64>(0),"review":r.get::<_,i64>(1),"lag_seconds":r.get::<_,f64>(2)});
        c.recycle();
        Ok(result)
    }
    pub async fn lease(&self) -> Result<Option<Intent>> {
        let c = self.0.get().await?;
        let rows = c
            .query_typed(
                "with next as (
            select ctid from qc_starts where accepted is null and not review and
                (due<=now() or deadline<=now())
            order by due limit 1 for update skip locked)
            update qc_starts set due=now()+interval '60 seconds',attempts=attempts+1,
            review=deadline<=now() or deadline>created+interval '24 hours' or
            (request->>'ttl_ms')::bigint is distinct from 172800000
            where ctid in(select ctid from next)
            returning request,attempts,review",
                &[],
            )
            .await
            .map_err(Error::other)?;
        c.recycle();
        Ok(rows.first().map(|r| Intent {
            request: r.get(0),
            attempt: r.get(1),
            review: r.get(2),
        }))
    }
    pub async fn deliver(&self, intent: Intent, target: &dyn StartTarget) -> Result<bool> {
        if intent.review {
            return Ok(false);
        }
        let j = &intent.request;
        let (accepted, problem, review) = match target.submit(j).await {
            Delivery::Accepted(id) => (Some(id), None, false),
            Delivery::Retry(code) => (None, Some(code), false),
            Delivery::Review(code) => (None, Some(code), true),
        };
        let c = self.0.get().await?;
        let rows = c
            .query_typed(
                "update qc_starts set accepted=$1::text::uuid,last_error=$2,review=$3,
             due=now()+$4::bigint*interval '1 second'
             where namespace=$5->>'namespace' and tenant=$5->>'tenant' and workflow=$5->>'workflow'
             and request_key=$5->>'key' and attempts=$6 and accepted is null returning 1",
                &[
                    (&accepted, Type::TEXT),
                    (&problem, Type::TEXT),
                    (&review, Type::BOOL),
                    (&backoff(intent.attempt), Type::INT8),
                    (j, Type::JSONB),
                    (&intent.attempt, Type::INT8),
                ],
            )
            .await
            .map_err(Error::other)?;
        c.recycle();
        Ok(accepted.is_some() && !rows.is_empty())
    }
}

fn backoff(attempt: i64) -> i64 {
    (1_i64 << attempt.clamp(0, 9)).min(300)
}

impl Target {
    pub async fn open(dsn: String, size: usize) -> Result<Self> {
        let pool = Pool::new(dsn.into(), size);
        let c = pool.get().await?;
        if c.query_typed(
            "select 1 where to_regprocedure('queuecumber.apply(text,jsonb)') is not null",
            &[],
        )
        .await
        .map_err(Error::other)?
        .is_empty()
        {
            return Err(Error::other("missing workflow schema"));
        }
        c.recycle();
        Ok(Self(pool))
    }
    async fn start(&self, j: &Value) -> std::result::Result<String, Delivery> {
        let mut c = self
            .0
            .get()
            .await
            .map_err(|_| Delivery::Retry("connection".into()))?;
        let tx = c.transaction().await.map_err(classify)?;
        tx.batch_execute("set local statement_timeout='10s'")
            .await
            .map_err(classify)?;
        let rows = tx
            .query_typed("select queuecumber.apply('start',$1)", &[(j, Type::JSONB)])
            .await
            .map_err(classify)?;
        let id = rows[0].try_get::<_, Value>(0).map_err(classify)?;
        let id = id
            .as_str()
            .filter(|v| !v.is_empty())
            .ok_or_else(|| Delivery::Retry("missing run ID".into()))?;
        tx.commit().await.map_err(classify)?;
        c.recycle();
        Ok(id.to_owned())
    }
}

fn classify(err: tokio_postgres::Error) -> Delivery {
    failure(err.code().map_or("connection", |s| s.code()))
}
fn failure(code: &str) -> Delivery {
    match code {
        "QC409" | "P0001" | "23505" | "23503" | "22023" => Delivery::Review(code.into()),
        _ => Delivery::Retry(code.into()),
    }
}
#[async_trait]
impl StartTarget for Target {
    async fn submit(&self, request: &Value) -> Delivery {
        self.start(request)
            .await
            .map(Delivery::Accepted)
            .unwrap_or_else(|e| e)
    }
}

#[async_trait]
impl queuecumber_core::IntentSource for Outbox {
    async fn status(&self) -> Result<Value> {
        self.status().await
    }
    async fn forward(&self, target: &dyn StartTarget) -> Result<Option<bool>> {
        let Some(intent) = self.lease().await? else {
            return Ok(None);
        };
        self.deliver(intent, target).await.map(Some)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn ambiguous_disconnects_retry_and_conflicts_require_review() {
        assert_eq!(failure("08006"), Delivery::Retry("08006".into()));
        assert_eq!(failure("QC409"), Delivery::Review("QC409".into()));
        assert_eq!([backoff(1), backoff(8), backoff(99)], [2, 256, 300]);
    }
}
