-- Additive extension. The v1 claim transaction still locks deployment, then session.
set local search_path=queuecumber,public;
alter table worker_sessions
 add column if not exists mode text not null default 'SERVING' check(mode in ('SERVING','DRAINING','DRAINED')),
 add column if not exists ready boolean not null default false,
 add column if not exists slots jsonb not null default '{}',
 add column if not exists manifest jsonb,
 add column if not exists drain_generation bigint;
create table if not exists activations(
 worker_group text, request_key text, request jsonb not null, generation bigint not null,
 primary key(worker_group,request_key));
create or replace function route_command() returns trigger language plpgsql as $$
begin
 select definition->>'pool' into strict new.pool
 from steps join catalog on name=handler
 where run_id=new.run_id and step_id=new.step_id;
 return new;
end$$;
create or replace trigger command_pool before insert on commands
 for each row execute function route_command();

create or replace function runtime(op text,j jsonb) returns jsonb language plpgsql
set search_path=queuecumber,pg_catalog as $$
declare
 sid uuid:=(j->>'session')::uuid;
 g deployments;
 u worker_sessions;
 prior activations;
 caps jsonb:=j->'slots';
 compatible jsonb; route record;
 expected bigint:=(j->>'generation')::bigint;
begin
 if op='activate' then
  select * into strict g from deployments where namespace='cloud' and worker_group=j->>'group' for update;
  if coalesce(j->>'key','')='' then raise exception 'request key required'; end if;
  select * into prior from activations where worker_group=g.worker_group and request_key=j->>'key';
  if found then
   if prior.request<>j then raise exception 'activation conflict'; end if;
   return to_jsonb(prior.generation);
  end if;
  if g.generation is distinct from expected then raise exception 'stale generation'; end if;
  select jsonb_object_agg(name,registration_id) into compatible from catalog;
  for route in select distinct queue,pool from routes order by queue,pool loop
   perform from worker_sessions w where w.build=j->>'build' and w.ready and w.active
    and w.mode='SERVING' and w.expires_at>clock_timestamp() and w.manifest=compatible
    and w.queue=route.queue and (w.slots->>route.pool)::int>0 for share;
   if not found then raise exception 'no ready compatible capacity'; end if;
  end loop;
  update deployments set generation=g.generation+1,build=j->>'build'
   where namespace=g.namespace and worker_group=g.worker_group;
  perform activate_schedules(j->>'build');
  insert into activations values(g.worker_group,j->>'key',j,g.generation+1);
  if g.build<>j->>'build' then
   update worker_sessions set active=false,ready=false,mode='DRAINING',drain_generation=g.generation+1
    where build=g.build and mode='SERVING';
  end if;
  perform pg_notify('queuecumber_ready','deployment');
  return to_jsonb(g.generation+1);
 end if;
 select * into strict g from deployments where namespace='cloud' and worker_group='cloud' for share;
 if op='register' then
  perform apply('register',j);
  update worker_sessions set manifest=(select jsonb_object_agg(name,registration_id) from catalog)
   where id=sid;
 end if;
 select * into strict u from worker_sessions where id=sid for update;
 if op='drain' then
  if u.mode<>'SERVING' and u.drain_generation=expected then return to_jsonb(u.mode); end if;
  if expected is distinct from g.generation then raise exception 'stale generation'; end if;
  update worker_sessions set active=false,ready=false,mode='DRAINING',drain_generation=expected
   where id=sid and mode='SERVING';
  perform pg_notify('queuecumber_ready','drain');
  return to_jsonb((select mode from worker_sessions where id=sid));
 elsif op='drained' then
  if u.mode='SERVING' or exists(select from attempts where session_id=sid and state='RUNNING') then
    raise exception 'session still busy'; end if;
  update worker_sessions set mode='DRAINED',active=false,ready=false,slots='{}' where id=sid;
  return 'true';
 elsif op in ('pulse','register') then
  if u.mode='DRAINED' then raise exception 'retired session'; end if;
  update worker_sessions set slots=caps,ready=(u.mode='SERVING' and (j->>'ready')::boolean is true),
   expires_at=clock_timestamp()+interval '20 seconds'
   where id=sid;
  return jsonb_build_object('mode',u.mode,'generation',g.generation,'admit',u.active and u.build=g.build and u.mode='SERVING');
 end if;
 raise exception 'unknown runtime command';
end$$;
