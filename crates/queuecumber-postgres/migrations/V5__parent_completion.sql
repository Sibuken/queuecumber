create or replace function deliver(r uuid) returns void language plpgsql as $$
declare x runs; link children; k text; v jsonb; cmd jsonb;
begin
 select * into strict x from runs where run_id=r for update;
 if x.closed_at is not null then return; end if;
 for link in update children c set outcome=jsonb_build_object('run_id',z.run_id,'status',z.status,'value',z.result)
 from runs z where c.parent=r and c.child=z.run_id and c.outcome is null and z.closed_at is not null returning c.* loop
  perform emit(r,jsonb_build_object('event',case when link.outcome->>'status'='SUCCEEDED' then 'ChildSucceeded' else 'ChildFailed' end,'step_id',link.path,'child',link.child,'value',link.outcome->'value','status',link.outcome->'status'));
  if x.intent is null and link.in_window then
   with released as (update commands set due_at=clock_timestamp() where command_id=(
    select q.command_id from children c join commands q on q.run_id=c.child
    where c.parent=r and c.group_step=link.group_step and q.due_at='infinity' and q.state='READY'
    order by c.ordinal limit 1) returning run_id)
   update children set in_window=true where child in (select run_id from released);
  end if;
 end loop;
 if x.closing is not null then
  -- Only failure needs to unwind pending compensations. close_run dismisses
  -- unused ones on success, cancellation or timeout.
  if not x.stopped and not exists(select from children where parent=r and outcome is null)
   and not exists(select from compensations where run_id=r
    and (state='ACTIVE' or (state='PENDING' and x.closing?'failure'))) then
   perform close_run(r,x.closing);
  end if;
  return;
 end if;
 select s.step_id,h.data into k,cmd from steps s join history h on h.run_id=s.run_id and h.seq=s.position
 where s.run_id=r and s.state='WAITING' and h.data->>'kind' in ('gather','wait_child');
 if not found then return; end if;
 if cmd->>'kind'='gather' then
  select jsonb_agg(outcome order by ordinal) into v from children where parent=r and group_step=k having bool_and(outcome is not null);
 else
  select outcome into v from children where parent=r and path=cmd->>'start';
 end if;
 if v is not null then perform answer(r,k,v); end if;
end$$;

-- Return true when a known failure must wait for an operator.
create function settle_compensation(r uuid,k text,o jsonb) returns boolean language plpgsql as $$
declare mode_name text;
begin
 update compensations set state=case when o?'success' then 'DONE' else 'FAILED' end
  where run_id=r and step_id=k and state='ACTIVE' returning mode into mode_name;
 if o?'failure' and mode_name='STOP' then
  update runs set status='NEEDS_REVIEW',stopped=true where run_id=r;
  perform emit(r,jsonb_build_object('event','CompensationStopped','step_id',k));
  return true;
 end if;
 return false;
end$$;

create or replace function activity_result(r uuid,k text,o jsonb,a uuid) returns void language plpgsql as $$
declare s steps; p jsonb; check_name text; ms bigint; cap bigint; i int;
 uncertain boolean:=o?'unknown'; retryable boolean:=coalesce((o->>'retryable')::boolean,false);
 x runs; cancelling boolean; pause_until timestamptz;
begin
 select * into strict s from steps where run_id=r and step_id=k for update;
 select * into strict x from runs where run_id=r;
 if x.closing?'resume_intent' then
  update runs set intent=x.closing->>'resume_intent',deadline_at=(x.closing->>'deadline_at')::timestamptz,
   closing=null where run_id=r returning * into x;
 end if;
 cancelling:=x.intent is not null or coalesce(x.deadline_at<=clock_timestamp(),false);
 if s.original is not null then
  k:=s.original;
  if o->>'failure'='EFFECT_ABSENT' then
   retryable:=true;
  elsif not o?'success' then
   if s.calls<2 and not cancelling then perform enqueue(r,s.step_id,500); return; end if;
   uncertain:=true;
  end if;
  select * into strict s from steps where run_id=r and step_id=k for update;
 end if;
 p:=s.policy->'retry';
 if not cancelling and s.calls<(p->>'max_attempts')::int and
 ((uncertain and (s.policy->>'idempotent')::boolean) or (not uncertain and retryable)) then
  cap:=(p->>'max_delay_ms')::bigint;
  ms:=least(cap,(p->>'initial_delay_ms')::bigint);
  for i in 2..s.calls loop
   exit when ms>=cap;
   ms:=least(cap,ms::numeric*(p->>'multiplier')::numeric)::bigint;
  end loop;
  if p->>'jitter'='full' then ms:=floor(random()*(ms+1)); end if;
  update steps set pending_unknown=uncertain where run_id=r and step_id=k;
  perform enqueue(r,k,ms);
  select due_at into strict pause_until from commands where run_id=r and step_id=k and state='READY';
  perform emit(r,jsonb_build_object('event','RetryScheduled','step_id',k,'delay_ms',ms,'due_at',pause_until),a);
  return;
 end if;
 if uncertain then
  check_name:=s.policy->>'reconcile';
  if check_name is not null and not exists(select from steps where run_id=r and original=k and position=s.calls) and not cancelling then
   insert into steps(run_id,step_id,handler,input,position,effect_id,original)
    values(r,'check/'||k||'/'||s.calls,check_name,s.input,s.calls,s.effect_id,k);
   perform enqueue(r,'check/'||k||'/'||s.calls);
   return;
  end if;
  perform emit(r,jsonb_build_object('event','NeedsReview','step_id',k,'reason','UNKNOWN'),a);
  update steps set state='NEEDS_REVIEW' where run_id=r and step_id=k;
  update runs set status='NEEDS_REVIEW' where run_id=r;
  return;
 end if;
 if not (o?'success' or o?'failure') then raise exception 'missing outcome'; end if;
 update steps set state='DONE',result=o,pending_unknown=false where run_id=r and step_id=k;
 perform emit(r,jsonb_build_object('event',case when o?'success' then 'ActivitySucceeded' else 'ActivityFailed' end,
    'step_id',k,'value',coalesce(o->'success',o->'failure')),a);
 if exists(select from compensations where run_id=r and step_id=k and state='ACTIVE') then
  if settle_compensation(r,k,o) then return; end if;
  if not cancelling then perform unwind(r); return; end if;
 end if;
 if cancelling then
  perform close_run(r,case when x.intent='CANCELLED'
   then '{"cancel":true}'::jsonb else '{"timeout":true}'::jsonb end);
 else
  update runs set status='RUNNING',required_revision=revision where run_id=r;
  perform enqueue(r,'');
 end if;
end$$;

create or replace function stop_run(r uuid,why text) returns void language plpgsql as $$
declare x runs; z uuid; k text; outcome jsonb:=case when why='CANCELLED' then '{"cancel":true}' else '{"timeout":true}' end;
begin
 select * into strict x from runs where run_id=r for update;
 if x.closed_at is not null or x.intent is not null or x.closing?'resume_intent' then return; end if;
 update runs set intent=why where run_id=r;
 for z in select c.child from children c join runs y on y.run_id=c.child
  where c.parent=r and y.started_at is null and y.closed_at is null order by c.ordinal for update of y loop
  update commands set state='CANCELLED' where run_id=z and state='READY';
  update steps set state='CANCELLED' where run_id=z;
  perform close_run(z,'{"cancel":true}');
 end loop;
 if x.status='NEEDS_REVIEW' then return; end if;
 if exists(select from attempts where run_id=r and step_id<>'' and state='RUNNING') then
  update runs set status='CANCELLING' where run_id=r;
  return;
 end if;
 update timers set state='CANCELLED' where run_id=r and state='ARMED';
 update attempts set state='LOST' where run_id=r and state='RUNNING';
 update commands set state='CANCELLED' where run_id=r and state in ('READY','CLAIMED');
 select coalesce(original,step_id) into k from steps where run_id=r and (original is not null or pending_unknown) and state in ('READY','RETRY_WAIT');
 update steps set state='CANCELLED' where run_id=r and state<>'DONE';
 if k is not null then
  perform activity_result(r,k,'{"unknown":"CANCELLED"}',null);
 else
  -- No attempt is in flight and there is no uncertain effect to review.
  update compensations set state='DISMISSED' where run_id=r and state='ACTIVE';
  perform close_run(r,outcome);
  perform deliver(r);
 end if;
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
  if op='signal' then
   -- Preserve duplicate acknowledgements while rejecting new signals during recovery.
   x.intent:=coalesce(x.intent,x.closing->>'resume_intent');
   return receive_signal(x,j);
  end if;
  if not pg_has_role(current_user,'qc','member') then raise exception 'permission denied'; end if;
  if op='rerun' then return rerun(x,j); end if;
  if not x.stopped or x.closed_at is not null or x.revision is distinct from (j->>'revision')::bigint or coalesce(trim(j->>'reason'),'')='' then raise exception 'invalid resume'; end if;
  update compensations set state='ACTIVE' where run_id=r and step_id=k and mode='STOP' and state='FAILED';
  if not found then raise exception 'invalid compensation'; end if;
  insert into audit(decision,run_id,step_id,actor,reason,request) values(d,r,k,current_user,j->>'reason',j);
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

-- V1 can leave a completed compensation ACTIVE, or a parent with only
-- unused compensations and no further child delivery to wake it.
do $$
declare x runs; s steps;
begin
 for x in select y.* from runs y
  where y.closed_at is null and y.status in ('WAITING','CANCELLING')
   and y.closing ?| array['success','cancel','timeout']
   and exists(select from compensations where run_id=y.run_id and state in ('PENDING','ACTIVE'))
  order by y.run_id for update loop
  for s in select t.* from steps t join compensations c using(run_id,step_id)
   where t.run_id=x.run_id and c.state='ACTIVE' loop
   if s.state='DONE' and s.result ?| array['success','failure'] then
    perform settle_compensation(x.run_id,s.step_id,s.result);
   elsif s.state='CANCELLED' and not s.pending_unknown then
    update compensations set state='DISMISSED' where run_id=x.run_id and step_id=s.step_id;
   end if;
  end loop;
  if not exists(select from children where parent=x.run_id and outcome is null) then
   perform deliver(x.run_id);
  end if;
 end loop;
end$$;
