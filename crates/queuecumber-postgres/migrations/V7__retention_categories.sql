-- Keep receipt expiry from scanning months of redacted audit entries.
create index receipt_expiry on audit (at) where request_hashes is not null;
create index audit_expiry on audit (at) where request_hashes is null;

-- The coordinator commits each category independently. Select the oldest
-- eligible audit entries using the same predicate as the corresponding index.
create function cleanup_category(t timestamptz, batch int, category text,
 out processed int, out lag_seconds double precision) language plpgsql
set search_path=queuecumber,pg_catalog as $$
declare policy retention; r uuid; oldest_due timestamptz;
begin
 if batch is null or batch not between 1 and 500 then raise exception 'invalid cleanup batch'; end if;
 select * into strict policy from retention;
 case category
 when 'history' then
   processed:=0;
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

-- Manual callers still request a single atomic pass over all categories.
create or replace function cleanup_batch(t timestamptz, batch int,
 out histories int, out full_batch boolean, out metrics jsonb) language plpgsql
set search_path=queuecumber,pg_catalog as $$
declare category text; result record;
begin
 full_batch:=false;
 metrics:='{}';
 foreach category in array array['history','logs','keys','receipts','audit'] loop
  select * into strict result from cleanup_category(t,batch,category);
  full_batch:=full_batch or result.processed=batch;
  if category='history' then
   histories:=result.processed;
  else
   metrics:=metrics || jsonb_build_object('cleanup_'||category||'_lag_seconds',result.lag_seconds);
  end if;
 end loop;
 metrics:=metrics || jsonb_build_object('cleanup_failed',0,'cleanup_batch_full',full_batch::int);
end$$;
