-- Extensions to the v1 transaction functions. Installed with 001 and 002 under the migration lock.
set local search_path=queuecumber,public;
alter table steps add column if not exists pending_unknown boolean not null default false;
alter table history add column if not exists registration text references catalog(registration_id);
update history h set registration=c.registration_id from catalog c
 where h.registration is null and h.data->>'event'='CommandRecorded' and c.name=h.data->>'handler';
create or replace function pin_command() returns trigger language plpgsql as $$
begin
 if new.data->>'event'='CommandRecorded' and new.data?'handler' then
  select registration_id into strict new.registration from catalog where name=new.data->>'handler';
 end if;
 return new;
end$$;
create or replace trigger pin_registration before insert on history for each row execute function pin_command();

alter table runs add column if not exists protocol_version text not null default '1.0',
 add column if not exists registration text references catalog(registration_id),
 add column if not exists workflow_ms bigint,
 add column if not exists active_key jsonb,
 add column if not exists closing jsonb,
 add column if not exists compensation_step text,
 add column if not exists stopped boolean not null default false;
update runs r set registration=c.registration_id from catalog c where r.workflow=c.name and r.registration is null;
create unique index if not exists active_work on runs(namespace,tenant,workflow,active_key)
 where closed_at is null and active_key is not null;
create table if not exists children(
 parent uuid references runs, path text, group_step text, ordinal int, child uuid unique references runs,
 outcome jsonb, primary key(parent,path), unique(parent,group_step,ordinal));
alter table children add column if not exists in_window boolean not null default true;
update children c set in_window=false where c.in_window and exists(
 select from commands q where q.run_id=c.child and q.state='READY' and q.due_at='infinity');
create table if not exists signals(
 run_id uuid references runs, signal_id text, schema_id text not null, payload jsonb not null,
 seq bigint, consumed text, primary key(run_id,signal_id),unique(run_id,consumed));
create table if not exists compensations(
 run_id uuid,step_id text,mode text check(mode in ('STOP','CONTINUE')),
 state text default 'PENDING',primary key(run_id,step_id),foreign key(run_id,step_id) references steps);
create table if not exists reruns(
 source uuid references runs,request_key text,request jsonb,target uuid references runs,
 primary key(source,request_key));
create table if not exists rerun_positions(
 source uuid references runs,target uuid references runs,ordinal int,primary key(source,target));
create index if not exists pending_expiry on runs(queue_deadline) where started_at is null and closed_at is null;
create index if not exists running_expiry on runs(deadline_at) where closed_at is null;

create or replace function pin_run() returns trigger language plpgsql as $$
declare d jsonb;
begin
 select definition into strict d from catalog where name=new.workflow;
 new.registration:=d->>'registration';
 new.workflow_ms:=(d->>'workflow_ms')::bigint;
 if d?'queue_ms' then new.queue_deadline:=new.eligible_at+(d->>'queue_ms')::bigint*interval '1 ms'; end if;
 return new;
end$$;
create or replace trigger pin_registration before insert on runs for each row execute function pin_run();

create or replace function answer(r uuid,k text,v jsonb) returns void language plpgsql as $$
declare typ text; name text; sid text;
begin
 select h.data->>'kind' into strict typ from steps s join history h on h.run_id=s.run_id and h.seq=s.position
 where s.run_id=r and s.step_id=k;
 name:=case typ when 'read_clock' then 'ClockRead' when 'start_child' then 'ChildStarted'
 when 'wait_signal' then 'SignalConsumed' when 'gather' then 'GatherCompleted'
 when 'wait_child' then 'ChildResult' when 'compensate' then 'Compensated' end;
 if typ='wait_signal' then select signal_id into strict sid from signals where run_id=r and consumed=k; end if;
 update steps set state='DONE',result=v where run_id=r and step_id=k and state='WAITING';
 if not found then return; end if;
 perform emit(r,jsonb_build_object('event',name,'step_id',k,'value',v,'signal_id',sid));
 perform enqueue(r,'');
end$$;

create or replace function launch_child(r uuid,k text,b jsonb,i int,held boolean) returns uuid language plpgsql as $$
declare x runs; id uuid:=gen_random_uuid(); origin uuid;
begin
 select * into strict x from runs where run_id=r;
 select source into origin from rerun_positions where target=r and ordinal=i;
 begin
  perform submit(jsonb_build_object('namespace',x.namespace,'tenant',x.tenant,'run',id,'key',id,
  'workflow',b->'handler','registration',b->'registration','input',b->'input'));
 exception when sqlstate 'QC409' then
  -- Keep the rejected position in collect without dispatching user code.
  insert into runs(run_id,namespace,tenant,workflow,workflow_id,input,status,result,closed_at)
   values(id,x.namespace,x.tenant,b->>'handler',id::text,b->'input','FAILED','"RESOURCE_CONFLICT"',clock_timestamp());
  perform emit(id,jsonb_build_object('event','WorkflowStarted','input',b->'input'));
  perform emit(id,'{"event":"WorkflowFailed","value":"RESOURCE_CONFLICT"}');
 end;
 update runs set source_run=origin where run_id=id;
 insert into children(parent,path,group_step,ordinal,child,in_window) values(r,b->>'step_id',k,i,id,not held);
 if held then update commands set due_at='infinity' where run_id=id; end if;
 return id;
end$$;

create or replace function close_run(r uuid,o jsonb) returns void language plpgsql as $$
declare st text:=case when o?'success' then 'SUCCEEDED' when o?'cancel' then 'CANCELLED'
 when o?'timeout' then 'TIMED_OUT' else 'FAILED' end;
begin
 if exists(select from children where parent=r and outcome is null) then
  update runs set closing=o,status=case when intent is null then 'WAITING' else 'CANCELLING' end where run_id=r;
  return;
 end if;
 update runs set status=st,result=coalesce(o->'success',o->'failure'),closing=null,closed_at=clock_timestamp()
 where run_id=r and closed_at is null;
 if not found then return; end if;
 update compensations set state='DISMISSED' where run_id=r and state='PENDING';
 perform emit(r,jsonb_build_object('event',case st when 'SUCCEEDED' then 'WorkflowSucceeded'
 when 'FAILED' then 'WorkflowFailed' when 'CANCELLED' then 'Cancelled' else 'TimedOut' end,
 'value',coalesce(o->'success',o->'failure')));
 perform pg_notify('queuecumber_ready','closed');
end$$;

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
  if not exists(select from children where parent=r and outcome is null) and not exists(select from compensations where run_id=r and state in ('ACTIVE','PENDING')) then perform close_run(r,x.closing); end if;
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

create or replace function consume_signal(r uuid,k text,typ text) returns boolean language plpgsql as $$
declare v jsonb;
begin
 update signals set consumed=k where run_id=r and signal_id=(select signal_id from signals
 where run_id=r and schema_id=typ and consumed is null order by seq limit 1) returning payload into v;
 if not found then return false; end if;
 update timers set state='CANCELLED' where run_id=r and step_id=k and state='ARMED';
 perform answer(r,k,v);
 return true;
end$$;

create or replace function receive_signal(x runs,j jsonb) returns jsonb language plpgsql as $$
declare prior signals; k text; typ text:=j->>'schema'; r uuid:=x.run_id;
begin
 select * into prior from signals where run_id=r and signal_id=j->>'id';
 if found then
  if prior.payload is distinct from j->'value' or prior.schema_id is distinct from typ then raise exception 'signal conflict'; end if;
  return to_jsonb(prior.seq);
 end if;
 if x.closed_at is not null or x.intent is not null or coalesce(j->>'id','')='' or not exists(
 select from catalog where name=x.workflow and definition->'signals' ? typ) then raise exception 'invalid signal'; end if;
 perform emit(r,jsonb_build_object('event','SignalReceived','id',j->'id','schema',typ,'value',j->'value'));
 insert into signals(run_id,signal_id,schema_id,payload,seq) values(r,j->>'id',typ,j->'value',x.revision+1);
 select s.step_id into k from steps s join history h on h.run_id=s.run_id and h.seq=s.position
 where s.run_id=r and s.state='WAITING' and h.data->>'kind'='wait_signal' and h.data->>'schema'=typ;
 if found then perform consume_signal(r,k,typ); end if;
 return to_jsonb(x.revision+1);
end$$;

create or replace function unwind(r uuid) returns void language plpgsql as $$
declare k text; x runs;
begin
 select * into strict x from runs where run_id=r;
 select c.step_id into k from compensations c join steps s using(run_id,step_id)
 where c.run_id=r and c.state='PENDING' order by s.position desc limit 1;
 if found then
  update compensations set state='ACTIVE' where run_id=r and step_id=k;
  update runs set status='WAITING',stopped=false where run_id=r;
  perform enqueue(r,k);
 elsif x.compensation_step is not null then
  update runs set compensation_step=null where run_id=r;
  perform answer(r,x.compensation_step,'null');
 else perform close_run(r,x.closing);
 end if;
end$$;

create or replace function compose(r uuid,o jsonb,a uuid) returns boolean language plpgsql as $$
declare cmd jsonb; k text; n bigint; i int:=0; b jsonb; child_id uuid; typ text;
begin
 for cmd in select value from jsonb_array_elements(o->'deferred') loop
  k:=cmd->>'step_id';
  if cmd->>'kind'<>'defer_compensation' or k is distinct from next_path(r) then raise exception 'invalid defer'; end if;
  perform emit(r,cmd||'{"event":"CommandRecorded"}',a);
  insert into steps(run_id,step_id,handler,input,position,effect_id,policy,state)
  select r,k,c.name,cmd->'input',x.revision,r::text||'/'||k,c.definition,'WAITING'
  from runs x,catalog c where x.run_id=r and c.name=cmd->>'handler' and c.registration_id=cmd->>'registration' and c.definition->>'kind'='activity';
  insert into compensations(run_id,step_id,mode) values(r,k,cmd->>'on_failure');
 end loop;
 if o?'success' or o?'failure' then
  if o?'failure' and exists(select from compensations where run_id=r and state='PENDING') then
   update runs set closing=o-'deferred' where run_id=r;
   perform unwind(r);
  else perform close_run(r,o-'deferred'); end if;
  return true;
 end if;
 cmd:=o->'command'; typ:=cmd->>'kind';
 if typ is null or typ='sleep' then return false; end if;
 k:=cmd->>'step_id';
 if k is distinct from next_path(r) then raise exception 'invalid command path'; end if;
 perform emit(r,cmd||'{"event":"CommandRecorded"}',a);
 update runs set status='WAITING' where run_id=r returning revision into n;
 insert into steps(run_id,step_id,position,state) values(r,k,n,'WAITING');
 case typ
 when 'read_clock' then perform answer(r,k,to_jsonb(floor(extract(epoch from clock_timestamp())*1000)));
 when 'start_child' then
  child_id:=launch_child(r,k,cmd,0,false);
  perform answer(r,k,to_jsonb(child_id));
 when 'gather' then
  for b in select value from jsonb_array_elements(cmd->'branches') loop
   perform launch_child(r,k,b,i,i>=(cmd->>'concurrency')::int);
   i:=i+1;
  end loop;
 when 'wait_child' then perform deliver(r);
 when 'wait_signal' then
  if not exists(select from runs x join catalog c on x.workflow=c.name where x.run_id=r and c.definition->'signals' ? (cmd->>'schema')) then raise exception 'undeclared signal'; end if;
  if not consume_signal(r,k,cmd->>'schema') and cmd->>'timeout_ms' is not null then
   insert into timers(run_id,step_id,due_at) values(r,k,clock_timestamp()+(cmd->>'timeout_ms')::bigint*interval '1 ms');
   perform pg_notify('queuecumber_ready','timer');
  end if;
 when 'compensate' then update runs set compensation_step=k where run_id=r; perform unwind(r);
 else raise exception 'unknown workflow command';
 end case;
 return true;
end$$;

create or replace function next_path(r uuid) returns text language sql as $$
 select 's'||(count(*)+1) from steps where run_id=r and step_id<>'' and original is null
$$;

create or replace function stop_run(r uuid,why text) returns void language plpgsql as $$
declare x runs; z uuid; k text; outcome jsonb:=case when why='CANCELLED' then '{"cancel":true}' else '{"timeout":true}' end;
begin
 select * into strict x from runs where run_id=r for update;
 if x.closed_at is not null or x.intent is not null then return; end if;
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
  perform close_run(r,outcome);
  perform deliver(r);
 end if;
end$$;

create or replace function workflow_tick() returns void language plpgsql as $$
declare r uuid;
begin
 for r in select run_id from runs where closed_at is null and intent is null
  and (deadline_at<=statement_timestamp() or (started_at is null and queue_deadline<=statement_timestamp()))
  order by run_id limit 32 for update skip locked loop
  perform stop_run(r,'TIMED_OUT');
 end loop;
 for r in select x.run_id from runs x where x.closed_at is null and exists(
  select from children c join runs y on y.run_id=c.child where c.parent=x.run_id and c.outcome is null and y.closed_at is not null)
  order by x.run_id limit 32 for update skip locked loop
  perform deliver(r);
 end loop;
end$$;

create or replace function start_work(j jsonb) returns jsonb language plpgsql as $$
declare prior request_keys; x runs; w text:=j->>'workflow'; ns text:=j->>'namespace'; project text:=j->>'tenant';
 id jsonb; ttl bigint:=(j->>'ttl_ms')::bigint;
begin
 if coalesce(j->>'key','')='' or ttl<=0 then raise exception 'invalid request key'; end if;
 perform pg_advisory_xact_lock(hashtextextended(jsonb_build_array(ns,project,w,j->'key')::text,1));
 select * into prior from request_keys where namespace=ns and tenant=project and workflow=w and key=j->>'key' for update;
 if found then
  if prior.expires_at>clock_timestamp() then
   if prior.request<>j-'run' then raise exception 'key conflict'; end if;
   return to_jsonb(prior.run_id);
  end if;
  delete from request_keys where namespace=ns and tenant=project and workflow=w and key=j->>'key';
 end if;
 if j?'dedup' then
  if not exists(select from catalog where name=w and registration_id=j->>'registration' and definition?'key_version') then raise exception 'invalid deduplication'; end if;
  perform pg_advisory_xact_lock(hashtextextended(jsonb_build_array(ns,project,w,j->'dedup')::text,2));
  select * into x from runs where namespace=ns and tenant=project and workflow=w and active_key=j->'dedup' and closed_at is null for update;
  if found then
   if x.input is distinct from j->'input' or x.registration<>j->>'registration' or
     (j->>'workflow_id' is not null and x.workflow_id<>j->>'workflow_id') then raise exception 'deduplication conflict'; end if;
   insert into request_keys(namespace,tenant,workflow,key,request,run_id) values(ns,project,w,j->>'key',j-'run',x.run_id);
   id:=to_jsonb(x.run_id);
  end if;
 end if;
 if id is null then
  id:=submit(j);
  if j?'dedup' then update runs set active_key=j->'dedup' where run_id=(j->>'run')::uuid; end if;
 end if;
 if ttl is not null then update request_keys set expires_at=clock_timestamp()+ttl*interval '1 ms'
  where namespace=ns and tenant=project and workflow=w and key=j->>'key'; end if;
 return id;
end$$;

create or replace function rerun(x runs,j jsonb) returns jsonb language plpgsql as $$
declare prev reruns; z uuid; id uuid:=gen_random_uuid(); data jsonb:=x.input; positions uuid[]; i int:=0;
begin
 if coalesce(j->>'key','')='' or coalesce(trim(j->>'reason'),'')='' then raise exception 'key and reason required'; end if;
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
