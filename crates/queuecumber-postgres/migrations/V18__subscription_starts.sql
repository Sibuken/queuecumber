-- Event starts are an independent capability. Existing definitions and
-- worker bindings grant signal delivery only.
alter table subscription_catalog add column starts jsonb not null default '{}';

create or replace function publish_subscription(b text,p jsonb,handlers jsonb) returns void language plpgsql
set search_path=pg_catalog,queuecumber,pg_temp as $$
declare registered jsonb; allowed jsonb:='{}'; rule jsonb; h jsonb; k text; target text;
begin
 select coalesce(jsonb_object_agg(w.key,jsonb_build_object(
   'registration',w.value->'registration','signals',w.value->'signals')),'{}')
 into registered from jsonb_each(handlers) w where w.value->>'kind'='workflow'
 and exists(select from jsonb_array_elements(p->'rules') r where r?'signal_id'
   and w.value->'signals'->(r->>'schema_id')=p->'schemas'->(r->>'schema_id'));
 for rule in select value from jsonb_array_elements(p->'rules') loop
  k:=rule->>'schema_id';
  if rule?'start' then
   target:=rule->>'start';
   h:=handlers->target;
   if h->>'kind' is distinct from 'workflow' or h->'definition'?'key_version'
      or h#>>'{definition,input}' is distinct from k
      or h->'input' is distinct from p->'schemas'->k or rule?'signal_id'
      or not (rule ?& array['event_id','input']) then raise exception 'UnknownWorkflow';end if;
   if rule?'ttl_ms' and (jsonb_typeof(rule->'ttl_ms')<>'number'
      or (rule->>'ttl_ms')::bigint not between 1 and 3153600000000)
      or (allowed ? target and allowed->target->'ttl_ms' is distinct from coalesce(rule->'ttl_ms','null'::jsonb))
   then raise exception 'InvalidTTL';end if;
   allowed:=allowed||jsonb_build_object(target,jsonb_build_object('ttl_ms',rule->'ttl_ms',
       'registration',h->'registration','schema_id',k));
  elsif not exists(select from jsonb_each(registered) t where t.value->'signals'->k=p->'schemas'->k)
  then raise exception 'UnknownSignal';end if;
 end loop;
 if exists(select from subscription_catalog where name=p->>'name' and version=p->>'version' and plan<>p)
 then raise exception 'DefinitionConflict';end if;
 insert into subscription_catalog(build,name,version,plan,targets,starts)
 values(b,p->>'name',p->>'version',p,registered,allowed) on conflict do nothing;
 if not exists(select from subscription_catalog c where c.build=b and c.name=p->>'name'
    and c.version=p->>'version' and c.plan=p and c.targets=registered and c.starts=allowed)
 then raise exception 'DefinitionConflict';end if;
end$$;

-- Check the winning scope. A wildcard may not rescue an exact binding
-- lacking credentials or permission for even one of the plan's starts.
create function subscription_match(c subscription_capabilities,s subscriptions)
returns table(binding jsonb,secret_ok boolean,targets_ok boolean)
language sql stable set search_path=pg_catalog,queuecumber,pg_temp as $$
 select scope,
        s.config#>>'{credential,kind}'='inline' or
          (scope->'versions') ? (s.config#>>'{credential,version}'),
        (cat.starts='{}' or (
          jsonb_typeof(scope->'start_targets')='array'
          and (scope->'start_targets') ?& array(select jsonb_object_keys(cat.starts))))
        -- Pure signal plans retain 0.8.1 recipient checks at dispatch.
        -- A mixed plan must also have a usable signal target.
        and (cat.targets='{}' or case when cat.starts='{}'
          then jsonb_array_length(scope->'targets')>0
          else cat.targets ?| array(select jsonb_array_elements_text(scope->'targets')) end)
 from jsonb_array_elements(c.scopes) scope
 join subscription_catalog cat on cat.build=c.build and cat.name=s.name and cat.version=s.version
 where scope->>'namespace'=s.namespace and scope->>'tenant'=s.tenant
 and scope->>'name'=s.name and scope->>'id' in ('*',s.id)
 and coalesce(scope->>'queue','default')=c.queue
 and scope->'endpoint'=s.config->'endpoint'
 and case s.config#>>'{credential,kind}'
   when 'ref' then scope->>'secret_id'=s.config#>>'{credential,id}'
     and (scope->>'provider') is not distinct from (s.config#>>'{credential,provider}')
   when 'inline' then scope->'inline'='true'::jsonb
   else false end
 and c.plans @> jsonb_build_array(jsonb_build_object('name',s.name,'version',s.version))
 order by (scope->>'id'=s.id) desc limit 1
$$;

revoke all on function subscription_match(subscription_capabilities,subscriptions) from public;

create or replace function subscription_scope(c subscription_capabilities,s subscriptions)
returns jsonb language sql stable set search_path=pg_catalog,queuecumber,pg_temp as $$
 select binding from subscription_match(c,s) where secret_ok and targets_ok
$$;

-- Placement snapshot only. Do not fetch a secret, open a channel or allocate an owner.
create function subscription_validate(j jsonb) returns jsonb language plpgsql stable security definer
set search_path=pg_catalog,queuecumber,pg_temp as $$
declare s subscriptions; b text; answer jsonb;
begin
 s.namespace:=j->>'namespace'; s.tenant:=j->>'tenant'; s.id:=j->>'id';
 s.name:=j->>'name'; s.version:=j->>'version'; s.config:=j->'config';
 select d.build into b from deployments d join subscription_catalog p on p.build=d.build
   where d.namespace='cloud' and d.worker_group='cloud'
   and p.name=s.name and p.version=s.version and p.plan=j->'plan';
 select jsonb_build_object(
   'published',b is not null,
   'binding',count(*)>0,
   'secret_version',coalesce(bool_or(m.secret_ok),false),
   'targets',coalesce(bool_or(m.secret_ok and m.targets_ok),false),
   'available',coalesce(bool_or(m.secret_ok and m.targets_ok and c.capacity>(
     select count(*) from subscription_owners o
      where o.session_id=c.session_id and o.lease_until>statement_timestamp()
        and (o.namespace,o.tenant,o.id)<>(s.namespace,s.tenant,s.id))),false))
 into answer
 from subscription_capabilities c join worker_sessions w on w.id=c.session_id
 cross join lateral subscription_match(c,s) m
 where c.build=b and w.build=b and c.queue=w.queue
   and w.mode='SERVING' and w.active and w.ready and w.expires_at>statement_timestamp();
 return answer;
end$$;
revoke all on function subscription_validate(jsonb) from public;

create or replace function subscription_dispatch(token jsonb,msg jsonb) returns jsonb language plpgsql security definer
set search_path=pg_catalog,queuecumber,pg_temp as $$
declare w worker_sessions; a subscription_capabilities; s subscriptions; o subscription_owners;
 sid uuid:=(token->>'session')::uuid; active_build text; allowed jsonb; receiver uuid; target text;
 scope jsonb; handler_def jsonb; ttl bigint; registration text; event_key text; created uuid; result jsonb;
 j jsonb; typ text:=msg->>'schema_id';
begin
 select build into active_build from deployments where namespace='cloud' and worker_group='cloud' for share;
 select * into w from worker_sessions where id=sid for share;
 select * into a from subscription_capabilities where session_id=sid for share;
 select * into s from subscriptions where (namespace,tenant,id)=(token->>'namespace',token->>'tenant',token->>'id') for share;
 select * into o from subscription_owners where (namespace,tenant,id)=(s.namespace,s.tenant,s.id) for share;
 if not found or active_build is null or a.session_id is null or w.build<>active_build or a.build<>active_build or a.queue<>w.queue
   or not ((w.active and w.ready and w.mode='SERVING') or w.mode='DRAINING')
   or s.desired<>'ENABLED' or s.incarnation<>o.incarnation or o.session_epoch<>a.session_epoch
   or o.assigned_revision<>s.revision or o.state<>'RUNNING' or subscription_token(o) is distinct from token
   or least(o.lease_until,w.expires_at)<=clock_timestamp() then return '"fenced"'; end if;
 scope:=subscription_scope(a,s);
 if scope is null then return '"denied"'; end if;
 if msg->>'outcome'='start' then
  target:=msg->>'workflow';
  select c.registration_id,c.definition,(p.starts->target->>'ttl_ms')::bigint
    into registration,handler_def,ttl from subscription_catalog p
    join catalog c on c.name=target and c.registration_id=p.starts->target->>'registration'
    where p.build=a.build and p.name=s.name and p.version=s.version
      and p.starts->target->>'schema_id'=typ and c.definition->>'kind'='workflow'
      and (scope->'start_targets') ? target;
  if not found then return '"denied"'; end if;
  if jsonb_typeof(msg->'event_id') is distinct from 'string'
     or octet_length(msg->>'event_id') not between 1 and 1024
     or not msg?'input' or msg->'input'='null' then return '"invalid"';end if;
  -- Scheduling keys go into B-tree indexes. Keep the bound independent
  -- of TOAST compression and classify deterministic failures before submit.
  if (handler_def?'lock_key' and octet_length(field_key(msg->'input',handler_def->'lock_key'))>1024)
     or (handler_def?'concurrency_key' and octet_length(field_key(msg->'input',handler_def->'concurrency_key'))>1024)
  then return '"scheduling_key"'; end if;
  -- Bound the index entry even for long, escaped IDs. Namespace, tenant
  -- and logical workflow are already columns in the request_keys PK.
  event_key:='subscription:'||encode(sha256(convert_to(
       jsonb_build_array(s.id,msg->>'event_id')::text,'UTF8')),'hex');
  created:=gen_random_uuid();
  -- A retry must not change the initial expiry or compare a new retention policy
  -- against the prior input. Only the transaction creating the run sets expiry.
  result:=start_work(jsonb_build_object('namespace',s.namespace,'tenant',s.tenant,
    'workflow',target,'registration',registration,'key',event_key,'run',created,
    'source',s.id,'input',msg->'input'));
  if ttl is not null and result=to_jsonb(created) then
   update request_keys set expires_at=clock_timestamp()+ttl*interval '1 ms'
    where namespace=s.namespace and tenant=s.tenant and workflow=target and key=event_key;
  end if;
  return jsonb_build_object('run_id',result,'outcome',
    case when result=to_jsonb(created) then 'started' else 'duplicate' end);
 end if;
 if msg?'outcome' and msg->>'outcome' is distinct from 'signal' then return '"invalid"';end if;
 allowed:=scope->'targets';
 j:=jsonb_build_object('namespace',s.namespace,'tenant',s.tenant,'id',msg->'signal_id','schema',typ,'value',msg->'payload');
 if msg?'run_id' then
  select run_id,workflow into receiver,target from runs where run_id=(msg->>'run_id')::uuid and namespace=s.namespace and tenant=s.tenant;
 else
  j:=j||jsonb_build_object('workflow_id',msg->'workflow_id','expected_run_id',msg->'expected_run_id');
  begin
   select t.recipient,t.handler into strict receiver,target from workflow_targets(j) t;
  exception when too_many_rows then return '"ambiguous"';when no_data_found then return '"missing"';end;
 end if;
 if receiver is null then return '"missing"';end if;
 if not coalesce(allowed ? target,false) or not exists(select from subscription_catalog p join catalog c on c.name=target
    where p.build=a.build and p.name=s.name and p.version=s.version
    and p.targets->target->>'registration'=c.registration_id
    and p.targets->target->'signals'->typ=p.plan->'schemas'->typ
    and (p.starts='{}' or exists(select from jsonb_array_elements(p.plan->'rules') r
      where r?'signal_id' and r->>'schema_id'=typ)))
 then return '"denied"';end if;
 if msg?'run_id' then
  return apply('signal',j||jsonb_build_object('run',receiver));
 end if;
 return route_signal(j||jsonb_build_object('authorized_run',receiver));
exception
 when sqlstate 'QC409' then return '"resource_conflict"';
 when raise_exception then
 if SQLERRM='missing scheduling key' then return '"scheduling_key"'; end if;
 if SQLERRM='quota mismatch' then return '"resource_conflict"'; end if;
 if SQLERRM in ('signal conflict','key conflict') then return '"conflict"';end if;
 if SQLERRM='invalid signal' then return '"unavailable"';end if;
 raise;
end$$;
