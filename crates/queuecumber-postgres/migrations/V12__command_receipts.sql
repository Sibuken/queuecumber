-- Keep live HTTP receipts and fingerprints of SDK recovery decisions.
-- Rows with neither are expired command metadata with no replay semantics.
alter table audit rename to command_receipts;
alter table command_receipts rename constraint audit_pkey to command_receipts_pkey;
alter index audit_lookup rename to command_receipts_lookup;
alter index audit_request_hashes rename to command_receipts_keys;
alter index audit_signal rename to command_receipts_signal;
drop index audit_expiry;
drop index receipt_expiry;

alter table command_receipts add column decision_hash bytea;
update command_receipts
set decision_hash=sha256(convert_to((request-'reason')::text,'UTF8'))
where request_hashes is null and request is not null;
delete from command_receipts where request_hashes is null and decision_hash is null;
alter table command_receipts
 drop constraint audit_run_id_step_id_fkey,
 drop column run_id, drop column step_id, drop column actor, drop column reason,
 drop column request, drop column outcome,
 add constraint command_receipt_kind check (
   (decision_hash is not null) <> (request_hashes is not null)
 );
create index receipt_expiry on command_receipts (at);
alter table retention drop constraint retention_check, drop column audit_ttl,
 add constraint retention_check check (least(success,failure,logs,receipt_ttl)>interval '0');
update reruns set request=request-'reason' where request ? 'reason';

create or replace function rerun(x runs,j jsonb) returns jsonb language plpgsql as $$
declare prev reruns; z uuid; id uuid:=gen_random_uuid(); data jsonb:=x.input; positions uuid[]; i int:=0;
begin
 if coalesce(j->>'key','')='' then raise exception 'key required'; end if;
 select * into prev from reruns where source=x.run_id and request_key=j->>'key';
 if found then
  if prev.request<>j then raise exception 'rerun conflict'; end if;
  return to_jsonb(prev.target);
 end if;
 if x.closed_at is null or exists(select from compensations where run_id=x.run_id and state not in ('DONE','DISMISSED')) then raise exception 'open or unsafe source'; end if;
 if (j->>'failed_only')::boolean then
  select array_agg(c.child order by c.ordinal),jsonb_agg(y.input order by c.ordinal) into positions,data
  from children c join runs y on c.child=y.run_id where parent=x.run_id and y.status in ('FAILED','TIMED_OUT');
  if positions is null or x.input is distinct from (select jsonb_agg(y.input order by c.ordinal)
    from children c join runs y on c.child=y.run_id where parent=x.run_id) then raise exception 'no matching failed group'; end if;
 else
  if x.status not in ('FAILED','TIMED_OUT') or exists(select from children where parent=x.run_id) then raise exception 'not a failed position'; end if;
  positions:=array[x.run_id];
 end if;
 foreach z in array positions loop
  perform from runs where run_id=z and namespace=x.namespace and tenant=x.tenant and closed_at is not null for update;
  if not found or exists(select from compensations where run_id=z and state not in ('DONE','DISMISSED'))
   or exists(select from steps where run_id=z and state='NEEDS_REVIEW')
   or exists(select from rerun_positions p join runs y on y.run_id=p.target where p.source=z and y.closed_at is null)
  then raise exception 'unsafe or active rerun'; end if;
 end loop;
 perform submit(jsonb_build_object('namespace',x.namespace,'tenant',x.tenant,'run',id,'key',id,
 'workflow',x.workflow,'registration',x.registration,'input',data,'workflow_id',x.workflow_id));
 update runs set source_run=x.run_id where run_id=id;
 insert into reruns values(x.run_id,j->>'key',j,id);
 foreach z in array positions loop
  insert into rerun_positions values(z,id,i);
  i:=i+1;
 end loop;
 return to_jsonb(id);
end$$;

create or replace function apply(op text,j jsonb) returns jsonb language plpgsql
set search_path=queuecumber,pg_catalog as $$
declare sid uuid:=(j->>'session')::uuid; r uuid:=(j->>'run')::uuid; x runs; k text:=j->>'step'; d uuid:=(j->>'decision')::uuid;
 t timestamptz; prev bytea; fingerprint bytea; cutoff timestamptz; due timestamptz; full_batch boolean;
begin
 if (select version from schema_version) is distinct from 1 then raise exception 'unsupported schema'; end if;
 case op
 when 'start' then return start_work(j);
 when 'signal','rerun','resume' then
  select * into strict x from runs where run_id=r and namespace=j->>'namespace' and tenant=j->>'tenant' for update;
  if op='signal' then
   -- Preserve duplicate acknowledgements while rejecting new signals during recovery.
   x.intent:=coalesce(x.intent,x.closing->>'resume_intent');
   return receive_signal(x,j);
  end if;
  if not pg_has_role(current_user,'qc','member') then raise exception 'permission denied'; end if;
  if op='rerun' then return rerun(x,j); end if;
  if d is null then raise exception 'missing decision'; end if;
  fingerprint:=sha256(convert_to(j::text,'UTF8'));
  select decision_hash into prev from command_receipts where decision=d;
  if found then
   if prev is distinct from fingerprint then raise exception 'decision conflict'; end if;
   return 'true';
  end if;
  if not x.stopped or x.closed_at is not null or x.revision is distinct from (j->>'revision')::bigint then raise exception 'invalid resume'; end if;
  update compensations set state='ACTIVE' where run_id=r and step_id=k and mode='STOP' and state='FAILED';
  if not found then raise exception 'invalid compensation'; end if;
  insert into command_receipts(decision,decision_hash) values(d,fingerprint);
  perform emit(r,jsonb_build_object('event','CompensationResumed','step_id',k,'decision',d));
  -- A reviewed retry may run after the original deadline. Keep the pending
  -- outcome until activity_result restores it. Only this step is authorized.
  if x.intent is null and x.deadline_at<=clock_timestamp() then
   perform stop_run(r,'TIMED_OUT');
   x.intent:='TIMED_OUT';
  end if;
  update runs set status='WAITING',stopped=false,intent=null,
   closing=case when x.intent is null then x.closing
    else jsonb_build_object('resume_intent',x.intent,'deadline_at',x.deadline_at) end,
   deadline_at=case when x.intent is null then x.deadline_at else 'infinity' end
   where run_id=r;
  perform enqueue(r,k);
 when 'permit' then return permit(j);
 when 'claim' then return (select claim(j,1));
 when 'claim_batch' then
  return (select coalesce(jsonb_agg(job order by pos),'[]'::jsonb)
          from claim(j,(j->>'capacity')::int) with ordinality as batch(job,pos));
 when 'finish' then return finish(j);
 when 'schedule' then
  if j->>'namespace' is distinct from j->'definition'->>'namespace' or j->>'tenant' is distinct from j->'definition'->>'tenant'
    or j->>'name' is distinct from j->'definition'->>'name' then raise exception 'schedule scope'; end if;
  perform install_schedule(j->'definition',null);
 when 'pause_schedule' then perform pause_schedule(j);
 when 'register' then
  insert into worker_sessions(id,node,build,handlers,active,expires_at,queue)
  values(sid,j->>'node',j->>'build',(select jsonb_agg(name) from catalog),coalesce((j->>'active')::boolean,true),clock_timestamp()+interval '20 seconds',coalesce(j->>'queue','default'));
 when 'pulse' then
  update worker_sessions set expires_at=clock_timestamp()+interval '20 seconds' where id=sid;
  return to_jsonb(found);
 when 'cancel_requested' then
  return to_jsonb(exists(select from attempts a join runs y using(run_id)
   where a.attempt_id=(j->'token'->>'attempt_id')::uuid and a.token=j->'token' and a.session_id=sid
     and a.state='RUNNING' and y.intent='CANCELLED'));
 when 'renew' then
  perform from attempts where attempt_id=(j->'token'->>'attempt_id')::uuid and token=j->'token' and session_id=sid for update;
  update attempts set lease_until=least(clock_timestamp()+interval '30 seconds',attempt_deadline)
   where attempt_id=(j->'token'->>'attempt_id')::uuid and token=j->'token' and session_id=sid and state='RUNNING' and lease_until>clock_timestamp() and attempt_deadline>clock_timestamp();
  return to_jsonb(found);
 when 'tick','delay' then
  if op='tick' then
   perform schedule_tick(clock_timestamp());
   cutoff:=clock_timestamp();
   full_batch:=process_due(cutoff);
  end if;
  select least((select min(due_at) from timers where state='ARMED'),
               (select min(lease_until) from attempts where state='RUNNING')) into due;
  -- After two short batches, any remaining overdue rows were skipped. Retry
  -- them soon, without hiding a nearer deadline that was not due at the scan.
  if op='tick' and not full_batch and due<=cutoff then
   due:=least(clock_timestamp()+interval '25 ms',
    (select min(due_at) from timers where state='ARMED' and due_at>cutoff),
    (select min(lease_until) from attempts where state='RUNNING' and lease_until>cutoff));
  end if;
  select least(due,(select min(next_at) from schedules where not paused),
   (select min(queue_deadline) from runs where started_at is null and closed_at is null),
   (select min(deadline_at) from runs where closed_at is null and intent is null),
   case when op='delay' then (select wake from ready_at(sid,j->'free')) end) into t;
  if t is null or not isfinite(t) then return to_jsonb(5000); end if;
  return to_jsonb(greatest(1,least(5000,ceil(extract(epoch from (t-clock_timestamp()))*1000)))::int);
 when 'resolve' then
  if not pg_has_role(current_user,'qc','member') or not j?'value' then raise exception 'invalid decision'; end if;
  select * into strict x from runs where run_id=r and namespace=j->>'namespace' and tenant=j->>'tenant' for update;
  if d is null then raise exception 'missing decision'; end if;
  fingerprint:=sha256(convert_to(j::text,'UTF8'));
  select decision_hash into prev from command_receipts where decision=d;
  if found then
   if prev is distinct from fingerprint then raise exception 'decision conflict'; end if;
   return 'true';
  end if;
  if x.status<>'NEEDS_REVIEW' or x.revision is distinct from (j->>'revision')::bigint or not exists
    (select from steps where run_id=r and step_id=k and state='NEEDS_REVIEW') then raise exception 'stale decision'; end if;
  insert into command_receipts(decision,decision_hash) values(d,fingerprint);
  perform emit(r,jsonb_build_object('event','Resolved','step_id',k,'decision',d,'outcome','confirm_success'));
  perform activity_result(r,k,jsonb_build_object('success',j->'value'),null);
 when 'cancel' then
  select * into strict x from runs where run_id=r and (not j?'namespace' or namespace=j->>'namespace' and tenant=j->>'tenant') for update;
  if x.closed_at is not null then return 'false'; end if;
  perform stop_run(r,'CANCELLED');
 else raise exception 'unknown operation'; end case;
 return 'true';
end$$;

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
   with removed as (
    delete from command_receipts where decision in(
     select decision from command_receipts where at<=t-policy.receipt_ttl
     order by at limit batch for update skip locked)
    returning at
   )
   select count(*),min(at)+policy.receipt_ttl into processed,oldest_due from removed;
 else raise exception 'invalid cleanup category';
 end case;
 -- A manual cleanup at infinity has no measurable elapsed time.
 lag_seconds:=case when oldest_due is null then 0
                   when isfinite(t) and isfinite(oldest_due)
                   then greatest(0,extract(epoch from t-oldest_due)) end;
end$$;

create or replace function cleanup_batch(t timestamptz, batch int,
 out histories int, out full_batch boolean, out metrics jsonb) language plpgsql
set search_path=queuecumber,pg_catalog as $$
declare category text; result record;
begin
 full_batch:=false;
 metrics:='{}';
 foreach category in array array['history','logs','keys','receipts'] loop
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
