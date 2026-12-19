set local search_path=queuecumber,public;
alter table worker_sessions add column if not exists queue text not null default 'default';
alter table commands add column if not exists fair text not null default '',
 add column if not exists registration text,add column if not exists rate_policy text,
 add column if not exists rate_key text,add column if not exists retry_at timestamptz;
alter table runs add column if not exists quota_name text, add column if not exists quota_key text,
 add column if not exists resource_key text, add column if not exists lock_ticket bigint;
create sequence if not exists lock_order;
create index if not exists open_locks on runs(namespace,resource_key,lock_ticket) where closed_at is null and resource_key is not null;
create table if not exists quotas(namespace text,name text,key text,capacity int not null check(capacity>0),
 primary key(namespace,name,key));
create table if not exists reservations(namespace text,name text,key text,run_id uuid references runs,
 primary key(namespace,name,key,run_id),foreign key(namespace,name,key) references quotas);
create table if not exists turns(namespace text,queue text,pool text,slot int default 0,last_keys jsonb default '{}',
 primary key(namespace,queue,pool));
create table if not exists rate_policies(policy text primary key,rate numeric not null check(rate>0),burst int not null check(burst>0));
create table if not exists buckets(namespace text,policy text references rate_policies,key text,
 balance numeric not null check(balance>=0),updated timestamptz not null,primary key(namespace,policy,key));
create table if not exists permits(attempt_id uuid references attempts,correlation text,policy text,key text,
 charged boolean,granted_at timestamptz default clock_timestamp(),primary key(attempt_id,correlation));

create or replace function field_key(v jsonb,path jsonb) returns text language plpgsql immutable strict as $$
declare key text;
begin
 key:=v #>> array(select jsonb_array_elements_text(path));
 if coalesce(key,'')='' then raise exception 'missing scheduling key'; end if;
 return key;
end$$;

create or replace function prepare_limits() returns trigger language plpgsql as $$
declare d jsonb;
begin
 select definition into strict d from catalog where name=new.workflow;
 new.version:=d->>'version';
 if new.closed_at is not null then return new; end if;
 if d?'lock_key' then
  new.resource_key:=field_key(new.input,d->'lock_key');
  perform pg_advisory_xact_lock(hashtextextended(jsonb_build_array(new.namespace,new.resource_key)::text,4));
  if d->>'lock_mode'='REJECT' and exists(select from runs where namespace=new.namespace
    and resource_key=new.resource_key and closed_at is null) then raise exception 'resource conflict' using errcode='QC409'; end if;
  new.lock_ticket:=nextval('queuecumber.lock_order');
 end if;
 if d?'concurrency_key' then
  new.quota_name:=d->>'limit_name';
  new.quota_key:=field_key(new.input,d->'concurrency_key');
  insert into quotas values(new.namespace,new.quota_name,new.quota_key,(d->>'concurrency_limit')::int) on conflict do nothing;
  if not exists(select from quotas where namespace=new.namespace and name=new.quota_name and key=new.quota_key
    and capacity=(d->>'concurrency_limit')::int) then raise exception 'quota mismatch'; end if;
 end if;
 return new;
end$$;
create or replace trigger run_limits before insert on runs for each row execute function prepare_limits();

create or replace function release_limits() returns trigger language plpgsql set search_path=queuecumber,pg_catalog as $$
begin
 delete from reservations where run_id=new.run_id;
 perform pg_notify('queuecumber_ready','release');
 return new;
end$$;
create or replace trigger free_limits after update of closed_at on runs for each row
 when (old.closed_at is null and new.closed_at is not null) execute function release_limits();

create or replace view routes as
 select name,registration_id,definition->>'pool' pool,coalesce(definition->>'queue','default') queue,
 definition->>'version' version from catalog;
insert into turns(namespace,queue,pool) select distinct namespace,queue,pool from commands on conflict do nothing;
create or replace function route_command() returns trigger language plpgsql as $$
declare d jsonb; v jsonb;
begin
 select definition,s.input into strict d,v from steps s join catalog on name=s.handler
 where s.run_id=new.run_id and s.step_id=new.step_id;
 new.pool:=d->>'pool';
 new.queue:=coalesce(d->>'queue','default');
 if not exists(select from turns where namespace=new.namespace and queue=new.queue and pool=new.pool) then
  insert into turns(namespace,queue,pool) values(new.namespace,new.queue,new.pool) on conflict do nothing;
 end if;
 new.registration:=d->>'registration';
 new.priority:=case d->>'priority' when 'high' then 2 when 'low' then 0 else 1 end;
 new.fair:=coalesce(field_key(v,d->'fairness_key'),'');
 new.rate_policy:=d->>'rate_policy';
 new.rate_key:=field_key(v,d->'rate_key');
 return new;
end$$;
update commands q set registration=c.registration_id,priority=1 from steps s join catalog c on c.name=s.handler
 where q.run_id=s.run_id and q.step_id=s.step_id and q.registration is null;
create index if not exists fair_ready on commands(namespace,queue,pool,priority,fair,due_at,command_id) where state='READY';

create or replace function blocked(x runs) returns text language plpgsql stable as $$
begin
 if x.resource_key is not null and exists(select from runs y where y.namespace=x.namespace
  and y.resource_key=x.resource_key and y.lock_ticket<x.lock_ticket and y.closed_at is null) then return 'LOCK'; end if;
 if x.started_at is null and x.quota_name is not null and
  (select count(*) from reservations where namespace=x.namespace and name=x.quota_name and key=x.quota_key)>=
  (select capacity from quotas where namespace=x.namespace and name=x.quota_name and key=x.quota_key) then return 'QUOTA'; end if;
 return null;
end$$;

create or replace view waiting_commands as
 select q.command_id,q.run_id,q.queue,q.pool,s.handler,c.version,
 case when c.name is null then 'UNKNOWN_ROUTE'
 when q.due_at='infinity' then 'WINDOW'
 when q.due_at>statement_timestamp() then 'DELAY'
 when q.retry_at>statement_timestamp() then 'RATE'
 when blocked(x) is not null then blocked(x)
 when not exists(select from worker_sessions u where u.queue=q.queue and u.expires_at>statement_timestamp()
   and u.mode='SERVING' and (u.manifest is null or (u.slots->>q.pool)::int>0)) then 'SLEEPING_POOL'
 when not exists(select from worker_sessions u join deployments g on u.build=g.build
   where g.namespace=q.namespace and u.queue=q.queue and u.active and u.expires_at>statement_timestamp()
   and u.handlers ? s.handler and (u.manifest is null or u.manifest->>s.handler=q.registration)) then 'UNAVAILABLE_BUILD'
 else 'WAITING_SLOT' end reason
 from commands q join runs x using(run_id) join steps s using(run_id,step_id)
 left join routes c on c.name=s.handler and c.registration_id=q.registration and c.queue=q.queue and c.pool=q.pool
 where q.state='READY';

-- Return zero on admission or the minimum delay in milliseconds. No sleeping in SQL.
create or replace function spend(ns text,p text,k text) returns bigint language plpgsql as $$
declare cfg rate_policies; b buckets; t timestamptz; credits numeric;
begin
 select * into strict cfg from rate_policies where policy=p;
 insert into buckets values(ns,p,k,cfg.burst,clock_timestamp()) on conflict do nothing;
 select * into strict b from buckets where namespace=ns and policy=p and key=k for update;
 t:=greatest(b.updated,clock_timestamp());
 credits:=least(cfg.burst,b.balance+extract(epoch from t-b.updated)*cfg.rate);
 if credits<1 then return greatest(1,ceil(1000*(1-credits)/cfg.rate)::bigint); end if;
 update buckets set balance=credits-1,updated=t where namespace=ns and policy=p and key=k;
 return 0;
end$$;
create table if not exists permit_requests(attempt_id uuid references attempts,correlation text,policy text not null,key text not null,
 primary key(attempt_id,correlation));
create or replace function permit(j jsonb) returns jsonb language plpgsql as $$
declare a attempts; p text:=j->>'policy'; k text:=j->>'key'; id text:=j->>'correlation'; old permits;
 cost boolean; ms bigint;
begin
 if coalesce(id,'') in ('','start') or coalesce(k,'')='' then raise exception 'invalid permit'; end if;
 select * into strict a from attempts where attempt_id=(j->'token'->>'attempt_id')::uuid and token=j->'token'
  and session_id=(j->>'session')::uuid and step_id<>'' for update;
 insert into permit_requests values(a.attempt_id,id,p,k) on conflict do nothing;
 if not exists(select from permit_requests where attempt_id=a.attempt_id and correlation=id and policy=p and key=k)
 then raise exception 'permit conflict';end if;
 select * into old from permits where attempt_id=a.attempt_id and correlation=id;
 if found then
  return '0';
 end if;
 if a.state<>'RUNNING' or least(a.lease_until,a.attempt_deadline)<=clock_timestamp() or exists(select from runs where run_id=a.run_id and intent is not null)
 then return '-1'; end if;
 cost:=not exists(select from permits where attempt_id=a.attempt_id and policy=p and key=k and correlation='start')
  or exists(select from permits where attempt_id=a.attempt_id and policy=p and key=k and not charged);
 if cost then
  ms:=spend(a.token->>'namespace',p,k);
  if clock_timestamp()+ms*interval '1 ms'>=a.attempt_deadline then return '-1'; end if;
  if ms>0 then return to_jsonb(ms); end if;
 end if;
 insert into permits(attempt_id,correlation,policy,key,charged) values(a.attempt_id,id,p,k,cost);
 return '0';
end$$;

create table if not exists schedule_catalog(build text,name text,definition jsonb not null,primary key(build,name));
create table if not exists schedules(
 name text primary key,owner text not null check(owner in ('code','api')),build text,
 definition jsonb not null,paused boolean not null default false,next_at timestamptz,pending timestamptz,
 merged bigint not null default 0,skipped bigint not null default 0);
create table if not exists schedule_slots(
 name text references schedules,scheduled_at_utc timestamptz,run_id uuid unique references runs,
 primary key(name,scheduled_at_utc));
create index if not exists schedule_due on schedules(next_at) where not paused;

-- Five numeric fields. Expand once per definition, outside the due-time scan.
create or replace function cron_field(expr text,lo int,hi int) returns jsonb language plpgsql immutable as $$
declare part text; bounds text; a int; b int; stride int; vals int[]:='{}';
begin
 foreach part in array string_to_array(expr,',') loop
  if part !~ '^([*]|[0-9]+(-[0-9]+)?)(/[0-9]+)?$' then raise exception 'invalid cron'; end if;
  bounds:=split_part(part,'/',1);
  stride:=coalesce(nullif(split_part(part,'/',2),'')::int,1);
  if bounds='*' then a:=lo;b:=hi;
  else a:=split_part(bounds,'-',1)::int;
   b:=coalesce(nullif(split_part(bounds,'-',2),'')::int,case when position('/' in part)>0 then hi else a end);
  end if;
  if a<lo or b>hi or a>b or stride<1 then raise exception 'invalid cron range'; end if;
  vals:=vals||array(select generate_series(a,b,stride));
 end loop;
 return to_jsonb(vals);
end$$;
create or replace function cron_spec(expr text) returns jsonb language plpgsql immutable as $$
declare f text[]:=regexp_split_to_array(trim(expr),'[[:space:]]+');
begin
 if cardinality(f)<>5 then raise exception 'expected five cron fields'; end if;
 return jsonb_build_array(cron_field(f[1],0,59),cron_field(f[2],0,23),cron_field(f[3],1,31),
 cron_field(f[4],1,12),cron_field(f[5],0,7),f[3]='*' or f[5]='*');
end$$;
create or replace function cron_time(d jsonb,base timestamptz,direction int) returns timestamptz language plpgsql stable as $$
declare t timestamptz:=date_trunc('minute',base,'UTC'); local_time timestamp; f jsonb:=d->'fields';
 dom boolean; dow boolean; distance int:=0;
begin
 if direction not in (1,-1) or f is null then raise exception 'invalid cron search'; end if;
 if direction=1 and t<base then t:=t+interval '1 minute'; end if;
 -- Enumerate actual UTC minutes. Gaps never match and folds have two distinct instants.
 while distance<8*366*1440 loop
  local_time:=t at time zone (d->>'zone');
  dom:=f->2 @> to_jsonb(extract(day from local_time)::int);
  dow:=f->4 @> to_jsonb(extract(dow from local_time)::int) or f->4 @> to_jsonb(extract(isodow from local_time)::int);
  if not (f->3 @> to_jsonb(extract(month from local_time)::int)) or
   not (case when (f->>5)::boolean then dom and dow else dom or dow end) then
   -- Keep minute resolution near local midnight, including offsets with partial hours.
   if extract(hour from local_time) between 2 and 21 then
    t:=t+direction*interval '1 hour';distance:=distance+60;continue;
   end if;
  elsif f->1 @> to_jsonb(extract(hour from local_time)::int) and f->0 @> to_jsonb(extract(minute from local_time)::int) then return t;
  end if;
  t:=t+direction*interval '1 minute';distance:=distance+1;
 end loop;
 raise exception 'cron has no occurrence';
end$$;

create or replace function install_schedule(d jsonb,b text) returns void language plpgsql as $$
declare kind text:=case when b is null then 'api' else 'code' end; first_at timestamptz:=(d->>'start')::timestamptz;
 ms bigint:=(d->>'interval_ms')::bigint; old schedules;
begin
 if not exists(select from catalog where name=d->>'workflow' and registration_id=d->>'registration' and definition->>'kind'='workflow')
  or not exists(select from pg_timezone_names where name=d->>'zone')
  or d->>'misfire' not in ('SKIP','COALESCE','CATCH_UP') or d->>'overlap' not in ('LATEST','SKIP','PARALLEL')
  or (d->>'catch_up')::int not between 1 and 100 or ms<=0 then raise exception 'invalid schedule'; end if;
 if d->>'cron' is not null then
  if ms is not null then raise exception 'conflicting schedule'; end if;
  d:=d||jsonb_build_object('fields',cron_spec(d->>'cron'));
  first_at:=cron_time(d,coalesce(first_at,clock_timestamp()),1);
 elsif ms is not null then first_at:=coalesce(first_at,clock_timestamp()+ms*interval '1 ms');
 elsif first_at is null then raise exception 'missing time'; end if;
 perform pg_advisory_xact_lock(hashtextextended(d->>'name',5));
 select * into old from schedules where name=d->>'name' for update;
 if found then
  if old.owner<>kind or old.definition->>'namespace'<>d->>'namespace' or old.definition->>'tenant'<>d->>'tenant' then raise exception 'schedule ownership'; end if;
  update schedules set build=b,definition=d,next_at=case when definition=d then next_at else first_at end,
   pending=case when definition=d then pending end where name=old.name;
 else insert into schedules(name,owner,build,definition,next_at) values(d->>'name',kind,b,d,first_at); end if;
 perform pg_notify('queuecumber_ready','schedule');
end$$;

create or replace function publish_schedule(d jsonb,b text) returns void language plpgsql as $$
declare active_build text;
begin
 select build into strict active_build from deployments where namespace=d->>'namespace' and worker_group='cloud' for share;
 insert into schedule_catalog values(b,d->>'name',d) on conflict do nothing;
 if not exists(select from schedule_catalog where build=b and name=d->>'name' and definition=d) then raise exception 'immutable schedule revision'; end if;
 if active_build=b then perform install_schedule(d,b); end if;
end$$;

create or replace function activate_schedules(b text) returns void language plpgsql as $$
declare d jsonb;
begin
 for d in select definition from schedule_catalog where build=b order by name loop perform install_schedule(d,b); end loop;
end$$;

create or replace function pause_schedule(j jsonb) returns void language plpgsql as $$
declare s schedules; ms bigint; t timestamptz:=clock_timestamp();
begin
 select * into strict s from schedules where name=j->>'name' and definition->>'namespace'=j->>'namespace'
 and definition->>'tenant'=j->>'tenant' for update;
 if s.paused=(j->>'paused')::boolean then return; end if;
 if s.paused and s.next_at<=t then
  ms:=(s.definition->>'interval_ms')::bigint;
  if ms is not null then s.next_at:=s.next_at+(1+floor(extract(epoch from t-s.next_at)*1000/ms))*ms*interval '1 ms';
  elsif s.definition?'fields' then s.next_at:=cron_time(s.definition,t+interval '1 microsecond',1);
  else s.next_at:=null; end if;
 end if;
 update schedules set paused=(j->>'paused')::boolean,next_at=s.next_at where name=s.name;
 perform pg_notify('queuecumber_ready','schedule');
end$$;

create or replace function schedule_tick(t timestamptz) returns void language plpgsql as $$
declare s schedules; d jsonb; ms bigint; last_at timestamptz; due timestamptz; slots timestamptz[];
 n bigint; depth int; id uuid; busy boolean; keep int;
begin
 for s in select * from schedules z where not paused and (next_at<=t or pending is not null and not exists(
  select from schedule_slots l join runs r using(run_id) where l.name=z.name and r.closed_at is null))
  order by next_at,name limit 16 for update skip locked loop
  d:=s.definition;slots:='{}';ms:=(d->>'interval_ms')::bigint;
  if s.next_at<=t then
   depth:=case when d->>'misfire'='CATCH_UP' then (d->>'catch_up')::int else 1 end;
   if ms is not null then
    n:=1+floor(extract(epoch from t-s.next_at)*1000/ms);
    last_at:=s.next_at+(n-1)*ms*interval '1 ms';
    s.next_at:=last_at+ms*interval '1 ms';
    keep:=least(n,depth);
    slots:=array(select last_at-i*ms*interval '1 ms' from generate_series(keep-1,0,-1) i);
   elsif d?'fields' then
    n:=0;
    while s.next_at<=t loop
     n:=n+1;last_at:=s.next_at;
     slots:=array_append(slots,last_at);
     if cardinality(slots)>depth then slots:=slots[2:]; end if;
     s.next_at:=cron_time(d,last_at+interval '1 minute',1);
    end loop;
   else n:=1;last_at:=s.next_at;slots:=array[last_at];s.next_at:=null; end if;
   if d->>'misfire'='SKIP' and t-last_at>=interval '1 second' then slots:='{}'; end if;
   if d->>'misfire'='COALESCE' then s.merged:=s.merged+n-1;
   else s.skipped:=s.skipped+n-cardinality(slots); end if;
  end if;
  if s.pending is not null and cardinality(slots)=0 then slots:=array[s.pending]; end if;
  s.pending:=null;
  select exists(select from schedule_slots l join runs r using(run_id) where l.name=s.name and r.closed_at is null) into busy;
  foreach due in array slots loop
   if busy and d->>'overlap'<>'PARALLEL' then
    if d->>'overlap'='LATEST' then s.pending:=due;else s.skipped:=s.skipped+1;end if;
    continue;
   end if;
   if exists(select from schedule_slots where name=s.name and scheduled_at_utc=due) then continue; end if;
   id:=gen_random_uuid();
   begin
    perform submit(jsonb_build_object('run',id,'key',id,'namespace',d->'namespace','tenant',d->'tenant',
     'workflow',d->'workflow','registration',d->'registration','input',d->'input'));
   exception when sqlstate 'QC409' then
    -- A rejected scheduled position must not roll back unrelated schedules.
    s.skipped:=s.skipped+1;
    continue;
   end;
   update runs set queue_deadline=t+(queue_deadline-eligible_at),eligible_at=t where run_id=id and isfinite(queue_deadline);
   update runs set eligible_at=t where run_id=id;
   update commands set due_at=t where run_id=id;
   insert into schedule_slots values(s.name,due,id);
   busy:=true;
  end loop;
  update schedules set next_at=s.next_at,pending=s.pending,merged=s.merged,skipped=s.skipped where name=s.name;
 end loop;
end$$;
