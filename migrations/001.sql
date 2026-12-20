create schema if not exists queuecumber;
set local search_path = queuecumber, public;
create table if not exists schema_version(version int primary key);
insert into schema_version select 1 where not exists(table schema_version);
do $$begin if (select version from schema_version) <> 1 then raise exception 'unsupported schema'; end if; end$$;

create table if not exists catalog(
 name text primary key, definition jsonb not null, registration_id text unique not null
);
create table if not exists deployments(
 namespace text,worker_group text,build text not null,generation bigint check(generation>0),
 primary key(namespace,worker_group));
insert into deployments values('cloud','cloud','001',1) on conflict do nothing;
create table if not exists worker_sessions(
 id uuid primary key,node text,build text,handlers jsonb,active boolean not null,
 registered_at timestamptz default clock_timestamp(),expires_at timestamptz not null);
create table if not exists request_keys(
 namespace text,tenant text,workflow text,key text,request jsonb not null,run_id uuid not null,
 expires_at timestamptz default 'infinity',primary key(namespace,tenant,workflow,key));
create table if not exists runs(
 run_id uuid primary key,namespace text not null check(namespace<>''),tenant text not null check(tenant<>''),
 workflow text references catalog,version text default '1',workflow_id text,source_run uuid,
 input jsonb not null,status text not null default 'QUEUED' check(status in
 ('QUEUED','RUNNING','WAITING','NEEDS_REVIEW','NON_DETERMINISTIC','SUCCEEDED','FAILED','CANCELLED','TIMED_OUT','CANCELLING')),
 revision bigint not null default 0 check(revision>=0),eligible_at timestamptz default clock_timestamp(),
 queue_deadline timestamptz default 'infinity',started_at timestamptz,deadline_at timestamptz default 'infinity',
 intent text,result jsonb,closed_at timestamptz,required_revision bigint default 1,
 check ((closed_at is not null)=(status in ('SUCCEEDED','FAILED','CANCELLED','TIMED_OUT'))));
create table if not exists steps(
 run_id uuid references runs,step_id text,handler text references catalog,input jsonb,position bigint,
 effect_id text,policy jsonb,state text check(state in ('READY','RUNNING','WAITING','RETRY_WAIT','DONE','NEEDS_REVIEW','CANCELLED')),
 epoch bigint default 0 check(epoch>=0),calls int default 0 check(calls>=0),result jsonb,
 original text,primary key(run_id,step_id),foreign key(run_id,original) references steps);
create table if not exists commands(
 command_id uuid primary key default gen_random_uuid(),run_id uuid,step_id text,
 namespace text,queue text default 'default',pool text,priority int default 0,due_at timestamptz not null,
 dispatch_no bigint check(dispatch_no>0),state text default 'READY' check(state in ('READY','CLAIMED','DONE','LOST','CANCELLED')),
 unique(run_id,step_id,dispatch_no),unique(run_id,step_id,command_id),foreign key(run_id,step_id) references steps);
create table if not exists attempts(
 attempt_id uuid primary key,run_id uuid,step_id text,command_id uuid unique,
 session_id uuid references worker_sessions,build text,generation bigint,base_revision bigint check(base_revision>0),
 epoch bigint check(epoch>0),lease_until timestamptz not null,attempt_deadline timestamptz not null,
 token jsonb not null,state text check(state in ('RUNNING','LOST','DONE')),message jsonb,ack jsonb,
 unique(run_id,step_id,epoch),unique(run_id,attempt_id),
 foreign key(run_id,step_id,command_id) references commands(run_id,step_id,command_id));
create table if not exists history(
 run_id uuid references runs,seq bigint check(seq>0),at timestamptz default clock_timestamp(),
 version int default 1,data jsonb not null,attempt_id uuid,primary key(run_id,seq),
 foreign key(run_id,attempt_id) references attempts(run_id,attempt_id));
create table if not exists timers(
 run_id uuid,step_id text,generation bigint default 1,due_at timestamptz not null,
 state text default 'ARMED' check(state in ('ARMED','FIRED','CANCELLED')),
 primary key(run_id,step_id,generation),foreign key(run_id,step_id) references steps);
create table if not exists audit(
 decision uuid primary key,run_id uuid,step_id text,actor text,reason text,request jsonb,at timestamptz default clock_timestamp(),
 foreign key(run_id,step_id) references steps);
create table if not exists conflicts(attempt_id uuid references attempts,at timestamptz default clock_timestamp());
create unique index if not exists live_command on commands(run_id,step_id) where state in ('READY','CLAIMED');
create unique index if not exists live_attempt on attempts(run_id,step_id) where state='RUNNING';
create index if not exists due_commands on commands(namespace,queue,pool,priority,due_at,command_id) where state='READY';
create index if not exists expired on attempts(lease_until,attempt_id) where state='RUNNING';
create index if not exists due_timers on timers(due_at,run_id) where state='ARMED';
create index if not exists recent on runs(namespace,tenant,eligible_at desc,run_id);
create index if not exists closed on runs(closed_at,run_id) where closed_at is not null;

create or replace function emit(r uuid,e jsonb,a uuid default null) returns void language plpgsql as $$
declare n bigint;
begin
 update runs set revision=revision+1 where run_id=r returning revision into strict n;
 insert into history(run_id,seq,data,attempt_id) values(r,n,e,a);
end$$;

create or replace function enqueue(r uuid,s text,delay_ms bigint default 0) returns void language plpgsql as $$
begin
 update steps set state=case when delay_ms>0 then 'RETRY_WAIT' else 'READY' end where run_id=r and step_id=s;
 insert into commands(run_id,step_id,namespace,pool,due_at,dispatch_no)
 select r,s,namespace,case when s='' then 'workflow' else 'async_io' end,
 clock_timestamp()+delay_ms*interval '1 millisecond',
 (select coalesce(max(dispatch_no),0)+1 from commands where run_id=r and step_id=s)
 from runs where run_id=r;
 perform pg_notify('queuecumber_ready','');
end$$;

create or replace function submit(j jsonb) returns jsonb language plpgsql as $$
declare r uuid:=(j->>'run')::uuid; w text:=j->>'workflow'; req jsonb:=j-'run'; prior request_keys;
begin
 if not exists(select from catalog where name=w and definition->>'kind'='workflow'
 and (not j?'registration' or registration_id=j->>'registration')) then raise exception 'unknown workflow'; end if;
 insert into request_keys(namespace,tenant,workflow,key,request,run_id)
 values(j->>'namespace',j->>'tenant',w,j->>'key',req,r) on conflict do nothing;
 if not found then
  select * into strict prior from request_keys where namespace=j->>'namespace' and tenant=j->>'tenant' and workflow=w and key=j->>'key' for update;
  if prior.request<>req then raise exception 'key conflict'; end if;
  return to_jsonb(prior.run_id);
 end if;
 insert into runs(run_id,namespace,tenant,workflow,workflow_id,input)
 values(r,j->>'namespace',j->>'tenant',w,coalesce(j->>'workflow_id',r::text),j->'input');
 perform emit(r,jsonb_build_object('event','WorkflowStarted','input',j->'input'));
 insert into steps(run_id,step_id,handler,input,position) values(r,'',w,j->'input',1);
 perform enqueue(r,'');
 return to_jsonb(r);
end$$;

create or replace function claim(j jsonb) returns jsonb language plpgsql as $$
declare
 u worker_sessions; g deployments; c commands; s steps; x runs; t timestamptz;
 cursor_row record; class record; ms bigint; max_active int;
 parent_id uuid; a uuid:=gen_random_uuid(); tok jsonb; h jsonb; lim timestamptz;
begin
 select * into strict g from deployments where namespace='cloud' and worker_group='cloud' for share;
 select * into u from worker_sessions where id=(j->>'session')::uuid and active and build=g.build for share;
 if not found then return null; end if;
 if u.expires_at<=clock_timestamp() or u.mode<>'SERVING' then return null; end if;
 select * into cursor_row from turns where namespace=g.namespace and queue=u.queue and pool=j->>'pool' for update skip locked;
 if not found then return null; end if;
 -- Each successful admission advances past empty classes, never accumulating debt.
 for class in select weight,min(offset_no) distance from generate_series(0,11) offset_no
  cross join lateral (select (array[2,2,2,2,2,2,2,2,1,1,1,0])[1+((cursor_row.slot+offset_no)%12)] weight) w
  group by weight order by distance loop
 for c in select q.* from commands q join runs y on y.run_id=q.run_id
  join steps st on st.run_id=q.run_id and st.step_id=q.step_id
  join routes rt on rt.name=st.handler and rt.registration_id=q.registration and rt.queue=q.queue and rt.pool=q.pool
  where q.namespace=g.namespace and q.pool=j->>'pool' and q.queue=u.queue and q.priority=class.weight
  and q.state='READY' and q.due_at<=statement_timestamp() and coalesce(q.retry_at,'-infinity')<=statement_timestamp()
  and u.handlers ? st.handler and (u.manifest is null or u.manifest->>st.handler=q.registration)
  and y.closed_at is null and y.deadline_at>statement_timestamp() and (y.started_at is not null or y.queue_deadline>statement_timestamp())
  and blocked(y) is null
  order by (q.fair<=coalesce(cursor_row.last_keys->>class.weight::text,'')),q.fair,q.due_at,q.command_id limit 32 loop
  select capacity into max_active from quotas l join runs y on y.namespace=l.namespace and y.quota_name=l.name and y.quota_key=l.key
   where y.run_id=c.run_id and y.started_at is null for update of l skip locked;
  select parent into parent_id from children where child=c.run_id;
  if found and exists(select from runs where run_id=c.run_id and started_at is null) then
   perform from runs where run_id=parent_id and intent is null and closed_at is null for update skip locked;
   if not found then continue; end if;
  end if;
  select * into x from runs where run_id=c.run_id and status in ('QUEUED','RUNNING','WAITING') for update skip locked;
  if not found then continue; end if;
  select * into s from steps where run_id=x.run_id and step_id=c.step_id and state in ('READY','RETRY_WAIT') for update skip locked;
  if not found or not (u.handlers ? s.handler) then continue; end if;
  perform from commands where command_id=c.command_id and state='READY' for update skip locked;
  if not found then continue; end if;
  t:=clock_timestamp();
  if u.expires_at<=t or c.due_at>t or x.deadline_at<=t or (x.started_at is null and x.queue_deadline<=t) then continue; end if;
  if blocked(x) is not null then continue; end if;
  if x.started_at is null and x.quota_name is not null then
   if max_active is null then continue; end if;
   insert into reservations values(x.namespace,x.quota_name,x.quota_key,x.run_id);
  end if;
  if c.rate_policy is not null then
   ms:=spend(x.namespace,c.rate_policy,c.rate_key);
   if ms>0 then
    update commands set retry_at=clock_timestamp()+ms*interval '1 ms' where command_id=c.command_id;
    continue;
   end if;
  end if;
  update turns set slot=(cursor_row.slot+class.distance+1)%12,
    last_keys=last_keys||jsonb_build_object(class.weight::text,c.fair)
   where namespace=g.namespace and queue=u.queue and pool=c.pool;
  if x.started_at is null and x.workflow_ms is not null then x.deadline_at:=t+x.workflow_ms*interval '1 ms'; end if;
  lim:=least(x.deadline_at,t+coalesce((s.policy->>'attempt_ms')::bigint,120000)*interval '1 ms');
  update runs set deadline_at=x.deadline_at,started_at=coalesce(started_at,t),status='RUNNING' where run_id=x.run_id;
  update steps set epoch=epoch+1,calls=calls+1,state='RUNNING' where run_id=x.run_id and step_id=c.step_id returning * into s;
  update commands set state='CLAIMED' where command_id=c.command_id;
  tok:=jsonb_build_object('run_id',x.run_id,'namespace',x.namespace,'tenant_id',x.tenant,'command_id',c.command_id,
    'attempt_id',a,'epoch',s.epoch,'step_id',s.step_id);
  insert into attempts(attempt_id,run_id,step_id,command_id,session_id,build,generation,base_revision,epoch,lease_until,attempt_deadline,token,state)
  values(a,x.run_id,s.step_id,c.command_id,u.id,u.build,g.generation,x.revision,s.epoch,least(t+interval '30 seconds',lim),lim,tok,'RUNNING');
  if c.rate_policy is not null then
   insert into permits(attempt_id,correlation,policy,key,charged) values(a,'start',c.rate_policy,c.rate_key,true);
  end if;
  if s.step_id='' then
   select jsonb_agg(data||case when registration is null then '{}'::jsonb else jsonb_build_object('registration',registration) end||jsonb_build_object('seq',seq,'at',floor(extract(epoch from at)*1000),'attempt',attempt_id) order by seq) into h from history where run_id=x.run_id;
  end if;
  return jsonb_build_object('token',tok,'session',u.id,'base',x.revision,'history',h,'handler',s.handler,'input',s.input,
    'previous',(select replace(attempt_id::text,'-','') from attempts where run_id=x.run_id and attempt_id<>a
      order by base_revision desc,epoch desc limit 1),
    'budget_ms',floor(extract(epoch from lim-t)*1000),'effect',s.effect_id,'number',s.calls,'deadline',floor(extract(epoch from lim)*1000),'reconcile',s.original is not null);
 end loop;
 end loop;
 return null;
end$$;

create or replace function activate(r uuid,o jsonb,a uuid) returns void language plpgsql as $$
declare cmd jsonb:=o->'command'; k text:=cmd->>'step_id'; d jsonb; n bigint;
begin
 if compose(r,o,a) then return; end if;
 if o?'command' then
  if k is distinct from ('s'||(select count(*)+1 from steps where run_id=r and step_id<>'' and original is null)) then raise exception 'invalid path'; end if;
  perform emit(r,cmd||jsonb_build_object('event','CommandRecorded'),a);
  select revision into n from runs where run_id=r;
  if cmd->>'kind'='sleep' then
   if (cmd->>'duration_ms')::bigint<0 then raise exception 'invalid timer'; end if;
   insert into steps(run_id,step_id,position,state) values(r,k,n,'WAITING');
   insert into timers(run_id,step_id,due_at) values(r,k,clock_timestamp()+(cmd->>'duration_ms')::bigint*interval '1 millisecond');
   perform pg_notify('queuecumber_ready','');
  else
   select definition into strict d from catalog where name=cmd->>'handler' and definition->>'kind'='activity';
   insert into steps(run_id,step_id,handler,input,position,effect_id,policy)
    values(r,k,cmd->>'handler',cmd->'input',n,r::text||'/'||k,d);
   perform enqueue(r,k);
  end if;
  update runs set status='WAITING' where run_id=r;
 elsif o?'divergence' then
  perform emit(r,jsonb_build_object('event','Divergence','details',o->'divergence'),a);
  update runs set status='NON_DETERMINISTIC' where run_id=r;
 else raise exception 'invalid activation'; end if;
end$$;

create or replace function activity_result(r uuid,k text,o jsonb,a uuid) returns void language plpgsql as $$
declare s steps; p jsonb; check_name text; ms bigint; cap bigint; i int;
 uncertain boolean:=o?'unknown'; retryable boolean:=coalesce((o->>'retryable')::boolean,false);
 cancelling boolean; pause_until timestamptz; mode_name text;
begin
 select * into strict s from steps where run_id=r and step_id=k for update;
 select intent is not null or deadline_at<=clock_timestamp() into cancelling from runs where run_id=r;
 cancelling:=coalesce(cancelling,false);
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
 if cancelling then
  perform close_run(r,case when (select intent from runs where run_id=r)='CANCELLED'
   then '{"cancel":true}'::jsonb else '{"timeout":true}'::jsonb end);
 elsif exists(select from compensations where run_id=r and step_id=k and state='ACTIVE') then
  update compensations set state=case when o?'success' then 'DONE' else 'FAILED' end
   where run_id=r and step_id=k returning mode into mode_name;
  if o?'failure' and mode_name='STOP' then
   update runs set status='NEEDS_REVIEW',stopped=true where run_id=r;
   perform emit(r,jsonb_build_object('event','CompensationStopped','step_id',k));
  else perform unwind(r); end if;
 else
  update runs set status='RUNNING',required_revision=revision where run_id=r;
  perform enqueue(r,'');
 end if;
end$$;

create or replace function finish(j jsonb,lost boolean default false) returns jsonb language plpgsql as $$
declare tok jsonb:=j->'token'; r uuid:=(tok->>'run_id')::uuid; k text:=tok->>'step_id';
 x runs; s steps; c commands; a attempts; o jsonb:=j->'out'; reply jsonb;
 stale jsonb:='{"status":"STALE"}'; answer text:='COMMITTED'; expired boolean;
begin
 select * into x from runs where run_id=r for update;
 select * into s from steps where run_id=r and step_id=k for update;
 select * into c from commands where command_id=(tok->>'command_id')::uuid and run_id=r and step_id=k for update;
 select * into a from attempts where attempt_id=(tok->>'attempt_id')::uuid and token=tok and session_id=(j->>'session')::uuid for update;
 if not found then return stale; end if;
 if a.ack is not null then
  if a.message=j then return a.ack||'{"status":"DUPLICATE"}'::jsonb; end if;
  insert into conflicts(attempt_id) values(a.attempt_id);
  return '{"status":"CONFLICT"}';
 end if;
 expired:=clock_timestamp()>=least(a.lease_until,a.attempt_deadline);
 if a.state<>'RUNNING' or s.epoch<>a.epoch or c.state<>'CLAIMED' or expired<>lost or x.closed_at is not null then return stale; end if;
 update attempts set state=case when lost then 'LOST' else 'DONE' end where attempt_id=a.attempt_id;
 update commands set state=case when lost then 'LOST' else 'DONE' end where command_id=c.command_id;
 update steps set state='DONE' where run_id=r and step_id=k;
 if o='{"not_sent":true}'::jsonb and not lost and k<>'' and x.intent is null then
  -- Only the local supervisor can prove that no IPC write was attempted.
  update steps set calls=calls-1 where run_id=r and step_id=k;
  perform enqueue(r,k);
 elsif k<>'' then
  perform activity_result(r,k,o,a.attempt_id);
 elsif lost or x.revision<>a.base_revision or (j->>'base')::bigint is distinct from a.base_revision then
  answer:='REVISION_CONFLICT';
  perform enqueue(r,'');
 else perform activate(r,o,a.attempt_id); end if;
 select jsonb_build_object('status',answer,'revision',revision) into reply from runs where run_id=r;
 if not lost then update attempts set message=j,ack=reply where attempt_id=a.attempt_id; end if;
 return reply;
end$$;

create or replace function tick() returns void language plpgsql as $$
declare a attempts; t timers;
begin
 perform workflow_tick();
 for a in select * from attempts where state='RUNNING' and lease_until<=clock_timestamp() order by run_id limit 16 loop
  perform from runs where run_id=a.run_id for update skip locked;
  if found then perform finish(jsonb_build_object('session',a.session_id,'token',a.token,'out','{"unknown":"LOST"}'::jsonb),true); end if;
 end loop;
 for t in select * from timers where state='ARMED' and due_at<=clock_timestamp() order by run_id limit 16 loop
  perform from runs where run_id=t.run_id and status='WAITING' for update skip locked;
  if not found then continue; end if;
  perform from steps where run_id=t.run_id and step_id=t.step_id and state='WAITING' for update skip locked;
  if not found then continue; end if;
  update timers set state='FIRED' where run_id=t.run_id and step_id=t.step_id and generation=t.generation and state='ARMED' and due_at<=clock_timestamp();
  if found then
   update steps set state='DONE' where run_id=t.run_id and step_id=t.step_id;
   perform emit(t.run_id,jsonb_build_object('event',case when exists(
    select from history where run_id=t.run_id and data->>'step_id'=t.step_id and data->>'kind'='wait_signal')
    then 'SignalTimedOut' else 'TimerFired' end,'step_id',t.step_id));
   perform enqueue(t.run_id,'');
  end if;
 end loop;
end$$;

create or replace function apply(op text,j jsonb) returns jsonb language plpgsql
set search_path=queuecumber,pg_catalog as $$
declare sid uuid:=(j->>'session')::uuid; r uuid:=(j->>'run')::uuid; x runs; k text:=j->>'step'; d uuid:=(j->>'decision')::uuid;
 t timestamptz; prev audit;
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
 when 'claim' then return claim(j);
 when 'finish' then return finish(j);
 when 'tick' then perform schedule_tick(clock_timestamp()); perform tick();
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
 when 'delay' then
  select least((select min(next_at) from schedules where not paused),(select min(queue_deadline) from runs where started_at is null and closed_at is null),(select min(deadline_at) from runs where closed_at is null and intent is null),(select min(due_at) from timers where state='ARMED'),
   (select min(lease_until) from attempts where state='RUNNING'),
   (select min(greatest(q.due_at,q.retry_at)) from commands q join runs y using(run_id)
    join worker_sessions u on u.id=sid and u.active and u.queue=q.queue
    where q.state='READY' and q.pool in (select jsonb_array_elements_text(j->'free')) and blocked(y) is null)) into t;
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
