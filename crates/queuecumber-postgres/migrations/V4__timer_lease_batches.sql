-- Count only available work towards each batch. Lock the run first as in
-- finish(). If a later lock is busy, roll back just that candidate's locks.
-- A single SKIP LOCKED join would retain locks on all those skipped runs.
create function process_due(cutoff timestamptz) returns boolean language plpgsql as $$
declare a attempts; t timers; original_step text; leases int:=0; fired int:=0;
begin
 perform workflow_tick();
 for a in select * from attempts where state='RUNNING' and lease_until<=cutoff order by run_id loop
  begin
   perform from runs where run_id=a.run_id for update skip locked;
   if not found then continue; end if;
   select original into original_step from steps
    where run_id=a.run_id and step_id=a.step_id for update nowait;
   -- A lost reconciliation attempt can also resolve its original step.
   if original_step is not null then
    perform from steps where run_id=a.run_id and step_id=original_step for update nowait;
   end if;
   perform from commands where command_id=a.command_id for update nowait;
   perform from attempts where attempt_id=a.attempt_id and state='RUNNING'
    and lease_until<=cutoff for update nowait;
   if not found then continue; end if;
  exception when lock_not_available then continue;
  end;
  perform finish(jsonb_build_object('session',a.session_id,'token',a.token,'out','{"unknown":"LOST"}'::jsonb),true);
  leases:=leases+1;
  exit when leases=16;
 end loop;
 for t in select * from timers where state='ARMED' and due_at<=cutoff order by run_id loop
  begin
   perform from runs where run_id=t.run_id and status='WAITING' for update skip locked;
   if not found then continue; end if;
   perform from steps where run_id=t.run_id and step_id=t.step_id and state='WAITING' for update nowait;
   if not found then continue; end if;
   -- enqueue() also updates the workflow step when resuming the run.
   perform from steps where run_id=t.run_id and step_id='' for update nowait;
   perform from timers where run_id=t.run_id and step_id=t.step_id and generation=t.generation for update nowait;
  exception when lock_not_available then continue;
  end;
  update timers set state='FIRED' where run_id=t.run_id and step_id=t.step_id and generation=t.generation and state='ARMED' and due_at<=clock_timestamp();
  if found then
   update steps set state='DONE' where run_id=t.run_id and step_id=t.step_id;
   perform emit(t.run_id,jsonb_build_object('event',case when exists(
    select from history where run_id=t.run_id and data->>'step_id'=t.step_id and data->>'kind'='wait_signal')
    then 'SignalTimedOut' else 'TimerFired' end,'step_id',t.step_id));
   perform enqueue(t.run_id,'');
   fired:=fired+1;
   exit when fired=16;
  end if;
 end loop;
 return leases=16 or fired=16;
end$$;

-- Keep the existing maintenance entry point for direct SQL callers.
create or replace function tick() returns void language plpgsql as $$
begin
 perform process_due(clock_timestamp());
end$$;

create or replace function apply(op text,j jsonb) returns jsonb language plpgsql
set search_path=queuecumber,pg_catalog as $$
declare sid uuid:=(j->>'session')::uuid; r uuid:=(j->>'run')::uuid; x runs; k text:=j->>'step'; d uuid:=(j->>'decision')::uuid;
 t timestamptz; prev audit; cutoff timestamptz; due timestamptz; full_batch boolean;
begin
 if (select version from schema_version) is distinct from 1 then raise exception 'unsupported schema'; end if;
 case op
 when 'start' then return start_work(j);
 when 'signal','rerun','resume' then
  select * into strict x from runs where run_id=r and namespace=j->>'namespace' and tenant=j->>'tenant' for update;
  if op='signal' then return receive_signal(x,j); end if;
  if not pg_has_role(current_user,'qc','member') then raise exception 'permission denied'; end if;
  if op='rerun' then return rerun(x,j); end if;
  if not x.stopped or x.intent is not null or x.revision is distinct from (j->>'revision')::bigint or coalesce(trim(j->>'reason'),'')='' then raise exception 'invalid resume'; end if;
  update compensations set state='PENDING' where run_id=r and step_id=k and mode='STOP' and state='FAILED';
  if not found then raise exception 'invalid compensation'; end if;
  insert into audit(decision,run_id,step_id,actor,reason,request) values(d,r,k,current_user,j->>'reason',j);
  perform emit(r,jsonb_build_object('event','CompensationResumed','step_id',k,'decision',d));
  perform unwind(r);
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
  if not pg_has_role(current_user,'qc','member') or coalesce(trim(j->>'reason'),'')='' or not j?'value' then raise exception 'invalid decision'; end if;
  select * into strict x from runs where run_id=r and namespace=j->>'namespace' and tenant=j->>'tenant' for update;
  select * into prev from audit where decision=d;
  if found then
   if prev.request<>j then raise exception 'decision conflict'; end if;
   return 'true';
  end if;
  if x.status<>'NEEDS_REVIEW' or x.revision is distinct from (j->>'revision')::bigint or not exists
    (select from steps where run_id=r and step_id=k and state='NEEDS_REVIEW') then raise exception 'stale decision'; end if;
  insert into audit(decision,run_id,step_id,actor,reason,request) values(d,r,k,current_user,j->>'reason',j);
  perform emit(r,jsonb_build_object('event','Resolved','step_id',k,'decision',d));
  perform activity_result(r,k,jsonb_build_object('success',j->'value'),null);
 when 'cancel' then
  select * into strict x from runs where run_id=r and (not j?'namespace' or namespace=j->>'namespace' and tenant=j->>'tenant') for update;
  if x.closed_at is not null then return 'false'; end if;
  perform stop_run(r,'CANCELLED');
 else raise exception 'unknown operation'; end case;
 return 'true';
end$$;
