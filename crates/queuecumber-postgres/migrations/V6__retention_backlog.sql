-- Each category has its own limit. Measure lag only on rows processed by
-- this pass so collecting metrics never requires a second backlog scan.
create function cleanup_batch(t timestamptz, batch int,
 out histories int, out full_batch boolean, out metrics jsonb) language plpgsql
set search_path=queuecumber,pg_catalog as $$
declare policy retention; r uuid;
 logs_removed int; keys_removed int; receipts_cleared int; audits_removed int;
 log_due timestamptz; key_due timestamptz; receipt_due timestamptz; audit_due timestamptz;
begin
 if batch is null or batch not between 1 and 500 then raise exception 'invalid cleanup batch'; end if;
 select * into strict policy from retention;
 histories:=0;
 for r in select x.run_id from runs x where x.purged_at is null and x.closed_at is not null
 and x.closed_at<=t-case when x.status in ('FAILED','TIMED_OUT') then policy.failure else policy.success end
 and not exists(select from children c join runs p on p.run_id=c.parent where c.child=x.run_id and (p.closed_at is null or c.outcome is null))
 and not exists(select from compensations where run_id=x.run_id and state not in ('DONE','DISMISSED'))
 and not exists(select from steps where run_id=x.run_id and state='NEEDS_REVIEW')
 and not exists(select from attempts where run_id=x.run_id and state='RUNNING')
 order by x.closed_at,x.run_id limit batch for update of x skip locked loop
  delete from history where run_id=r;
  delete from graph_nodes where run_id=r;
  update runs set purged_at=t where run_id=r;
  histories:=histories+1;
 end loop;

 with due as (
  select l.attempt_id,least(a.ended_at+policy.logs,l.expires_at) as expiry
  from log_buffers l join attempts a using(attempt_id)
  where a.ended_at<=t-policy.logs or l.expires_at<=t limit batch for update of l skip locked
 ), removed as (
  delete from log_buffers l using due where l.attempt_id=due.attempt_id returning due.expiry
 )
 select count(*),min(expiry) into logs_removed,log_due from removed;

 with removed as (
  delete from request_keys where ctid in(select ctid from request_keys
   where isfinite(expires_at) and expires_at<=t limit batch for update skip locked)
  returning expires_at
 )
 select count(*),min(expires_at) into keys_removed,key_due from removed;

 with cleared as (
  update audit set request_hashes=null,signal_id=null,status=null,response=null
  where decision in(select decision from audit where request_hashes is not null
   and at<=t-policy.receipt_ttl limit batch for update skip locked)
  returning at
 )
 select count(*),min(at)+policy.receipt_ttl into receipts_cleared,receipt_due from cleared;

 with removed as (
  delete from audit where decision in(select a.decision from audit a
   where a.at<=t-policy.audit_ttl and a.request_hashes is null and
   (a.run_id is null or exists(select from runs x where x.run_id=a.run_id and x.purged_at is not null))
   limit batch for update skip locked)
  returning at
 )
 select count(*),min(at)+policy.audit_ttl into audits_removed,audit_due from removed;

 full_batch:=batch in (histories,logs_removed,keys_removed,receipts_cleared,audits_removed);
 -- A manual cleanup at infinity has no measurable elapsed time.
 select jsonb_build_object('cleanup_failed',0,'cleanup_batch_full',full_batch::int) ||
        jsonb_object_agg('cleanup_'||category||'_lag_seconds',
         case when expiry is null then 0
              when isfinite(t) and isfinite(expiry) then greatest(0,extract(epoch from t-expiry)) end)
 into metrics
 from (values ('logs',log_due),('keys',key_due),('receipts',receipt_due),('audit',audit_due))
  as deadlines(category,expiry);
end$$;

-- Preserve the history count for SQL callers and older coordinators.
create or replace function cleanup(t timestamptz, batch int) returns int language sql
set search_path=queuecumber,pg_catalog as $$
 select histories from cleanup_batch(t,batch)
$$;
