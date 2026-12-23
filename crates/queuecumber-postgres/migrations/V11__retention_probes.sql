-- Probe cleanup_due for the oldest unpurged run under each retention
-- policy. Fixed offsets preserve the order of closed_at. Calendar months
-- and local clock transitions require computing the actual expiry per row.
create or replace function monitoring() returns jsonb language sql set search_path=queuecumber,pg_catalog as $$
 select jsonb_build_object(
 'queue_depth',(select count(*) from commands where state='READY' and due_at<=now()),
 'queue_age_seconds',(select greatest(0,extract(epoch from now()-min(due_at))) from commands where state='READY' and due_at<=now()),
 'dispatch_seconds',(select greatest(0,max(extract(epoch from a.began_at-q.due_at))) from attempts a join commands q using(command_id) where a.began_at>now()-interval '5 minutes'),
 'timer_lag_seconds',(select greatest(0,extract(epoch from now()-min(due_at))) from timers where state='ARMED'),
 'leases',(select count(*) from attempts where state='RUNNING'),
 'expired_leases',(select count(*) from attempts where state='LOST'),
 'retries',(select count(*) from history where data->>'event'='RetryScheduled'),
 'failures',(select count(*) from runs where status in ('FAILED','TIMED_OUT','NON_DETERMINISTIC')),
 'drain_seconds',(select greatest(0,extract(epoch from now()-min(draining_at))) from worker_sessions where mode='DRAINING'),
 'cleanup_lag_seconds',(select greatest(0,extract(epoch from now()-(
   select case when current_setting('TimeZone') in ('UTC','Etc/UTC','GMT')
    and extract(year from p.success)=0 and extract(month from p.success)=0
    and extract(year from p.failure)=0 and extract(month from p.failure)=0
    then least(
     (select closed_at + p.success from runs where purged_at is null and closed_at is not null
      and closed_at<=now()-p.success and status not in ('FAILED','TIMED_OUT')
      order by closed_at,run_id limit 1),
     (select closed_at + p.failure from runs where purged_at is null and closed_at is not null
      and closed_at<=now()-p.failure and status in ('FAILED','TIMED_OUT')
      order by closed_at,run_id limit 1))
    else (select min(closed_at+case when status in ('FAILED','TIMED_OUT') then p.failure else p.success end)
           from runs where purged_at is null and closed_at is not null) end
    from retention p)))),
 'log_drops',(select count(*) from log_buffers where incomplete))
$$;

create or replace function cleanup_category(t timestamptz, batch int, category text,
 out processed int, out lag_seconds double precision) language plpgsql
set search_path=queuecumber,pg_catalog as $$
declare policy retention; r uuid; oldest_due timestamptz;
begin
 if batch is null or batch not between 1 and 500 then raise exception 'invalid cleanup batch'; end if;
 select * into strict policy from retention;
 case category
 when 'history' then
   processed:=0;
   -- Bound the index scan independently of status. Keep the exact cutoff
   -- and all eligibility checks below, including for calendar intervals.
   for r in select x.run_id from runs x where x.purged_at is null and x.closed_at is not null
   and x.closed_at<=greatest(t-policy.success,t-policy.failure)
   and x.closed_at<=t-case when x.status in ('FAILED','TIMED_OUT') then policy.failure else policy.success end
   and not exists(select from children c join runs p on p.run_id=c.parent where c.child=x.run_id and (p.closed_at is null or c.outcome is null))
   and not exists(select from compensations where run_id=x.run_id and state not in ('DONE','DISMISSED'))
   and not exists(select from steps where run_id=x.run_id and state='NEEDS_REVIEW')
   and not exists(select from attempts where run_id=x.run_id and state='RUNNING')
   order by x.closed_at,x.run_id limit batch for update of x skip locked loop
    delete from history where run_id=r;
    delete from graph_nodes where run_id=r;
    update runs set purged_at=t where run_id=r;
    processed:=processed+1;
   end loop;
 when 'logs' then
   with due as (
    select l.attempt_id,least(a.ended_at+policy.logs,l.expires_at) as expiry
    from log_buffers l join attempts a using(attempt_id)
    where a.ended_at<=t-policy.logs or l.expires_at<=t limit batch for update of l skip locked
   ), removed as (
    delete from log_buffers l using due where l.attempt_id=due.attempt_id returning due.expiry
   )
   select count(*),min(expiry) into processed,oldest_due from removed;
 when 'keys' then
   with removed as (
    delete from request_keys where ctid in(select ctid from request_keys
     where isfinite(expires_at) and expires_at<=t limit batch for update skip locked)
    returning expires_at
   )
   select count(*),min(expires_at) into processed,oldest_due from removed;
 when 'receipts' then
   with cleared as (
    update audit set request_hashes=null,signal_id=null,status=null,response=null
    where decision in(select decision from audit where request_hashes is not null
     and at<=t-policy.receipt_ttl order by at limit batch for update skip locked)
    returning at
   )
   select count(*),min(at)+policy.receipt_ttl into processed,oldest_due from cleared;
 when 'audit' then
   with removed as (
    delete from audit where decision in(select a.decision from audit a
     where a.at<=t-policy.audit_ttl and a.request_hashes is null and
     (a.run_id is null or exists(select from runs x where x.run_id=a.run_id and x.purged_at is not null))
     order by at limit batch for update skip locked)
    returning at
   )
   select count(*),min(at)+policy.audit_ttl into processed,oldest_due from removed;
 else raise exception 'invalid cleanup category';
 end case;
 -- A manual cleanup at infinity has no measurable elapsed time.
 lag_seconds:=case when oldest_due is null then 0
                   when isfinite(t) and isfinite(oldest_due)
                   then greatest(0,extract(epoch from t-oldest_due)) end;
end$$;
