//! Read-only dashboard summaries and scheduler previews.
use super::database;
use queuecumber_core::management::{Operation, Outcome, failure, require};
use serde_json::Value;
use tokio_postgres::Transaction;

pub(super) async fn attention(tx: &Transaction<'_>, r: &Operation<'_>) -> Outcome<Value> {
    // Match the root list, including a successful parent with a failed child.
    // Avoid materializing run cards and evaluating their unrelated projections.
    let sql = "select jsonb_strip_nulls(jsonb_build_object(
        'errors',(select count(*) from (
            select distinct coalesce(p.parent,x.run_id)
            from runs x left join children p on p.child=x.run_id
            where x.namespace=$1 and x.tenant=$2
              and x.status in ('FAILED','TIMED_OUT','NON_DETERMINISTIC')
              and (p.parent is null or (x.status<>'NON_DETERMINISTIC'
               and not exists(select from children gp where gp.child=p.parent)))
            limit 100) e),
        'review',(select count(*) from (select from runs
          where namespace=$1 and tenant=$2 and closed_at is null and status='NEEDS_REVIEW' limit 100) r),
        'divergence',(select count(*) from (select from runs
          where namespace=$1 and tenant=$2 and status='NON_DETERMINISTIC' limit 100) d),
        'effects',case when $3 then (select count(*) from (select from open_reviews
          where namespace=$1 and tenant=$2 limit 100) v) end,
        'delivery',case when $4 then (select count(*) from (select from outbox
          where namespace=$1 and tenant=$2 and state='exhausted' limit 100) n) end,
        'unavailable',case when $5 then (select count(*) from (
          select distinct w.queue,w.pool,w.reason from waiting_commands w
          join commands q using(command_id) where q.namespace=$1
            and w.reason in ('UNAVAILABLE_BUILD','SLEEPING_POOL','UNKNOWN_ROUTE') limit 100) u) end,
        'drains',case when $6 then (select count(*) from (select from worker_sessions
          where mode='DRAINING' and draining_at<now()-interval '5 minutes' limit 100) w) end))";
    let rights = &r.grant.rights;
    Ok(tx
        .query_one(
            sql,
            &[
                &r.scope.namespace,
                &r.scope.tenant,
                &rights.contains("review.resolve"),
                &rights.contains("notifications.read"),
                &rights.contains("queues.read"),
                &rights.contains("workers.read"),
            ],
        )
        .await
        .map_err(database)?
        .get(0))
}

pub(super) async fn capacity(tx: &Transaction<'_>, r: &Operation<'_>) -> Outcome<Value> {
    // Subtract running attempts per worker before summing spare slots. A draining
    // session can still hold leases but cannot accept new work.
    let sql = "with sessions as (
          select id,queue,slots,active and ready and mode='SERVING' as accepting
          from worker_sessions where expires_at>now() and mode<>'DRAINED'
        ), offered as (
          select s.id,s.queue,e.key pool,e.value::bigint slots
          from sessions s cross join lateral jsonb_each_text(s.slots) e
          where s.accepting
        ), occupied as (
          select s.id,s.queue,c.pool,count(*) busy from attempts a join sessions s on s.id=a.session_id
          join commands c using(command_id) where a.state='RUNNING' and c.namespace=$1
          group by s.id,s.queue,c.pool
        ), capacity as (
          select queue,pool,sum(coalesce(busy,0)) busy,
            sum(greatest(coalesce(slots,0)-coalesce(busy,0),0)) free
          from offered full join occupied using (id,queue,pool) group by queue,pool
        ), waiting as (
          select queue,pool,count(*) pending,
           greatest(0,floor(extract(epoch from now()-min(greatest(due_at,retry_at))
             filter(where greatest(due_at,retry_at)<=now()))))::bigint age_seconds
          from commands where namespace=$1 and state='READY' group by queue,pool
        )
        select jsonb_build_object('as_of',now(),'items',coalesce(jsonb_agg(jsonb_build_object(
          'queue',queue,'pool',pool,'busy',coalesce(busy,0),'free',coalesce(free,0),
          'pending',coalesce(pending,0),'age_seconds',coalesce(age_seconds,0)) order by queue,pool),'[]'))
        from capacity full join waiting using(queue,pool) where pool is not null";
    Ok(tx
        .query_one(sql, &[&r.scope.namespace])
        .await
        .map_err(database)?
        .get(0))
}

pub(super) async fn preview(tx: &Transaction<'_>, r: &Operation<'_>) -> Outcome<Value> {
    let q = r.query;
    let zone = q["zone"].as_str();
    // The scheduler uses the same lookup and recurrence functions. Never pass
    // NULL to cron_spec, including when PostgreSQL folds immutable expressions.
    let values = match (
        q["cron"].as_str(),
        q["interval_ms"].as_i64(),
        q["at"].as_str(),
    ) {
        (Some(cron), None, None) => {
            require(
                cron.split_whitespace().count() == 5,
                failure(422, "INVALID_CRON"),
            )?;
            tx.query_one(
                "with recursive spec as (
                select jsonb_build_object('zone',$1::text,'fields',cron_spec($2)) d
              ), cron(n,t) as (
                select 1,cron_time(d,now(),1) from spec
                union all select n+1,cron_time(d,t+interval '1 minute',1)
                from spec cross join cron where n<5
              ) select jsonb_agg(t order by t) from cron",
                &[&zone, &cron],
            )
            .await
        }
        (None, Some(ms), None) => {
            tx.query_one(
                "select jsonb_agg(now()+i*$1::bigint*interval '1 millisecond' order by i)
          from generate_series(1,5)i",
                &[&ms],
            )
            .await
        }
        (None, None, Some(at)) => {
            tx.query_one("select jsonb_build_array($1::text::timestamptz)", &[&at])
                .await
        }
        _ => return Err(failure(400, "INVALID_REQUEST")),
    }
    .map_err(database)?
    .get::<_, Value>(0);
    require(
        tx.query_one(
            "select exists(select from pg_timezone_names where name=$1)",
            &[&zone],
        )
        .await
        .map_err(database)?
        .get(0),
        failure(422, "INVALID_ZONE"),
    )?;
    Ok(serde_json::json!({"times":values}))
}
