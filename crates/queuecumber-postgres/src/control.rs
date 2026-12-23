//! PostgreSQL management, independent identity store and webhook deliveries.
use crate::pool::Pool;
use async_trait::async_trait;
use queuecumber_core::{Notification, Notifications, Projection, ReadModel, View};
use serde_json::{Value, json};
use std::io::{Error, Result};
use tokio_postgres::types::{ToSql, Type};

pub struct Views(Pool);
impl Views {
    pub fn new(dsn: String) -> Self {
        Self(Pool::new(dsn.into(), 4).named("qc-control"))
    }
}
type Arg<'a> = (&'a (dyn ToSql + Sync), Type);

#[async_trait]
impl ReadModel for Views {
    async fn read(&self, request: &Projection) -> Result<Option<Value>> {
        let Projection {
            operation,
            cluster,
            namespace: ns,
            tenant,
            path,
        } = request;
        let group = path["group"].as_str();
        let id = path["id"].as_str();
        if matches!(operation, View::GetSchedule) && id.is_none()
            || matches!(operation, View::GetDeployment) && group.is_none()
        {
            return Err(Error::other("missing projection identifier"));
        }
        fn text(s: &(dyn ToSql + Sync)) -> Arg<'_> {
            (s, Type::TEXT)
        }
        let (query, params): (&str, Vec<Arg<'_>>) = match operation {
            View::ListWorkers => ("select id worker_session_id,mode state,slots,queue,draining_at,
                mode='DRAINING' and draining_at<now()-interval '5 minutes' overdue,build build_id,
                active and expires_at>now() active,
                (select count(*) from attempts where session_id=u.id and state='RUNNING') draining,
                ready and expires_at>now() ready from worker_sessions u", vec![]),
            View::GetDeployment => ("select worker_group \"group\",build build_id,generation,
                (select to_jsonb(s) || jsonb_strip_nulls(jsonb_build_object('evictions_per_second',
                 (select metrics->'log_evictions_per_second' from worker_sessions
                  where sampled_at>now()-interval '10 seconds' order by sampled_at desc limit 1)))
                 from log_storage s) log_storage from deployments
                where namespace=$1 and worker_group=$2", vec![text(ns), text(&group)]),
            View::ListQueues => ("with pending as (
                select w.queue,w.pool,w.reason,greatest(q.due_at,q.retry_at) as due
                from waiting_commands w join commands q using(command_id) where q.namespace=$1)
                select queue,pool,reason,count(*) as depth,
                coalesce(floor(extract(epoch from statement_timestamp()-min(due)
                filter(where isfinite(due) and due<=statement_timestamp()))),0)::bigint as age_seconds,
                min(due) filter(where isfinite(due) and due>statement_timestamp()) as next_due_at
                from pending group by queue,pool,reason
                order by age_seconds desc,depth desc,queue,pool,reason", vec![text(ns)]),
            View::ListLimits => ("select name,capacity,count(run_id) used from quotas left join
                reservations using(namespace,name,key) where namespace=$1 group by name,key,capacity", vec![text(ns)]),
            View::ListReviews => ("select run_id,revision,attempt_id,effect_id,step_id from open_reviews
                where namespace=$1 and tenant=$2", vec![text(ns), text(tenant)]),
            View::ListAudit => ("select decision as command_id,actor as subject,binding->>2 as target,
                binding->>1 as action,at,outcome,reason from audit
                where binding->0->>'cluster'=$1 and binding->0->>'namespace'=$2
                and binding->0->>'tenant'=$3 order by at desc", vec![text(cluster), text(ns), text(tenant)]),
            View::ListNotifications => ("select event_id,kind,total,state,attempts from outbox
                where namespace=$1 and tenant=$2 order by created_at desc", vec![text(ns), text(tenant)]),
            View::ListSchedules | View::GetSchedule => ("select name id,owner,version,paused,skipped,next_at,merged,
                definition->>'zone' zone,definition->>'workflow' workflow,
                definition->>'cron' cron,definition->'interval_ms' interval_ms from schedules
                where definition->>'namespace'=$1 and definition->>'tenant'=$2 and name=coalesce($3,name)",
                vec![text(ns), text(tenant), text(&id)]),
        };
        let mut c = self.0.get().await?;
        let tx = c.transaction().await.map_err(Error::other)?;
        tx.batch_execute(
            "set transaction isolation level repeatable read,read only;
            set local search_path=queuecumber,pg_catalog;
            set local statement_timeout=3000;
            set local timezone='UTC'",
        )
        .await
        .map_err(Error::other)?;
        let sql = format!("select to_jsonb(item) from ({query}) item");
        let rows = tx.query_typed(&sql, &params).await.map_err(Error::other)?;
        tx.commit().await.map_err(Error::other)?;
        c.recycle();
        let mut items = rows.into_iter().map(|row| {
            let mut item: Value = row.get(0);
            if let Some(fields) = item.as_object_mut() {
                fields.retain(|_, v| !v.is_null());
            }
            item
        });
        if matches!(operation, View::GetDeployment | View::GetSchedule) {
            Ok(items.next())
        } else {
            Ok(Some(json!({"items":items.collect::<Vec<_>>()})))
        }
    }
}

pub struct Webhooks(Pool);
impl Webhooks {
    pub fn new(dsn: String) -> Self {
        Self(Pool::new(dsn.into(), 1))
    }
}
#[async_trait]
impl Notifications for Webhooks {
    async fn claim(&self, destinations: &[String]) -> Result<Option<Notification>> {
        let c = self.0.get().await?;
        c.query_typed(
            "update queuecumber.outbox set state='exhausted' where state='sending'
            and attempts>=3 and due<=now()",
            &[],
        )
        .await
        .map_err(Error::other)?;
        let rows = c.query_typed("with candidate as (select event_id from queuecumber.outbox o where due<=now()
            and state in ('pending','sending') and attempts<3 and destination=any($1)
            and exists(select from queuecumber.destinations d where
                d.namespace=o.namespace and d.tenant=o.tenant and d.name=o.destination)
            order by due limit 1 for update skip locked)
            update queuecumber.outbox o set attempts=attempts+1,state='sending',due=now()+interval '15 seconds'
            from candidate a where a.event_id=o.event_id returning o.event_id::text,o.destination,o.kind,o.total,o.attempts",
            &[(&destinations,Type::TEXT_ARRAY)]).await.map_err(Error::other)?;
        c.recycle();
        rows.first()
            .map(|r| {
                Ok(Notification {
                    id: r.try_get(0).map_err(Error::other)?,
                    destination: r.try_get(1).map_err(Error::other)?,
                    kind: r.try_get(2).map_err(Error::other)?,
                    total: r.try_get(3).map_err(Error::other)?,
                    attempt: r.try_get(4).map_err(Error::other)?,
                })
            })
            .transpose()
    }
    async fn complete(&self, event: &Notification, delivered: bool) -> Result<()> {
        let state = if delivered {
            "delivered"
        } else if event.attempt >= 3 {
            "exhausted"
        } else {
            "pending"
        };
        let c = self.0.get().await?;
        c.query_typed(
            "update queuecumber.outbox set state=$1,due=now()+$2*interval '250 milliseconds'
            where event_id=$3::text::uuid and attempts=$4 and state='sending'",
            &[
                (&state, Type::TEXT),
                (&(1i32 << event.attempt), Type::INT4),
                (&event.id, Type::TEXT),
                (&event.attempt, Type::INT4),
            ],
        )
        .await
        .map_err(Error::other)?;
        c.recycle();
        Ok(())
    }
}

mod cache;
mod commands;
mod pages;

use queuecumber_core::management::{Failure, INTERNAL, MISSING, OFFLINE, failure};
fn database(err: tokio_postgres::Error) -> Failure {
    let Some(db) = err.as_db_error() else {
        return OFFLINE;
    };
    let code = db.code().code();
    match code {
        "P0002" => MISSING,
        "P0001" => {
            let msg = db.message();
            if ["invalid", "missing", "cron"]
                .iter()
                .any(|s| msg.starts_with(s))
            {
                return failure(422, "CONFLICT");
            }
            failure(
                409,
                match msg {
                    "stale generation" => "STALE_GENERATION",
                    "no ready compatible capacity" => "NO_CAPACITY",
                    "signal conflict" => "SIGNAL_CONFLICT",
                    _ => "CONFLICT",
                },
            )
        }
        "QC409" => failure(409, "CONFLICT"),
        s if s.starts_with("23") => failure(409, "CONFLICT"),
        s if s.starts_with("22") => failure(422, "INVALID_VALUE"),
        s if s.starts_with("08") || s.starts_with("57") || s.starts_with("40") => OFFLINE,
        _ => {
            eprintln!("management database error {code}");
            INTERNAL
        }
    }
}
