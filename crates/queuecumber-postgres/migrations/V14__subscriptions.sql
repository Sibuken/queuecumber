-- Native event plans are not workflow routes and never consume executor slots.
create table subscription_catalog (
 build text, name text, version text, plan jsonb not null, targets jsonb not null,
 primary key(build,name,version)
);
create table subscription_sets (
 namespace text, tenant text, name text, revision bigint not null default 0,
 primary key(namespace,tenant,name)
);
create table subscriptions (
 namespace text, tenant text, id text, incarnation uuid not null default gen_random_uuid(),
 name text not null, version text not null, config jsonb not null,
 generation bigint check(generation>0), revision bigint not null default 1,
 restart_counter bigint not null default 0, desired text not null check(desired in ('ENABLED','PAUSED','REMOVED')),
 updated_at timestamptz not null default clock_timestamp(),
 primary key(namespace,tenant,id)
);
create index subscription_group on subscriptions(namespace,tenant,name,id);
create index subscription_enabled on subscriptions(name,version) where desired='ENABLED';
create table subscription_secrets (
 namespace text,tenant text,id text,incarnation uuid not null,key_id text not null, sealed text not null,
 primary key(namespace,tenant,id),foreign key(namespace,tenant,id) references subscriptions
);
create table subscription_capabilities (
 session_id uuid primary key references worker_sessions(id) on delete cascade,
 build text not null, queue text not null, plans jsonb not null, capacity integer not null check(capacity between 1 and 1000),
 session_epoch bigint not null default 1, role text not null, drivers jsonb not null, scopes jsonb not null
);
create table subscription_owners (
 namespace text,tenant text,id text,reader_id text default 'main' check(reader_id='main'),
 session_id uuid, epoch bigint not null default 0,session_epoch bigint,incarnation uuid,
 assignment_id uuid,lease_until timestamptz, assigned_revision bigint, applied_revision bigint,
 state text not null default 'STOPPED',connected_at timestamptz,retry_at timestamptz,
 error_kind text,reconnects bigint not null default 0,channel_generation bigint not null default 0,
 primary key(namespace,tenant,id,reader_id),foreign key(namespace,tenant,id) references subscriptions
);
create index subscription_expiry on subscription_owners(lease_until);
create unique index subscription_assignment on subscription_owners(assignment_id) where assignment_id is not null;
create index subscription_sessions on subscription_owners(session_id);
create index subscription_retry on subscription_owners(retry_at) where retry_at is not null;
create table subscription_commands (
 namespace text,tenant text,request_id uuid,fingerprint bytea not null, result jsonb not null,
 expires_at timestamptz not null default clock_timestamp()+interval '24 hours',
 primary key(namespace,tenant,request_id)
);
create index subscription_command_expiry on subscription_commands(expires_at);

create function publish_subscription(b text,p jsonb,handlers jsonb) returns void language plpgsql
set search_path=pg_catalog,queuecumber,pg_temp as $$
declare registered jsonb; k text;
begin
 select jsonb_object_agg(h.key,jsonb_build_object('registration',h.value->'registration','signals',h.value->'signals'))
 into registered from jsonb_each(handlers) h where h.value->>'kind'='workflow'
 and exists(select from jsonb_each(p->'schemas') s where h.value->'signals'->s.key=s.value);
 for k in select jsonb_object_keys(p->'schemas') loop
  if not exists(select from jsonb_each(registered) t where t.value->'signals'->k=p->'schemas'->k) then
   raise exception 'UnknownSignal'; end if;
 end loop;
 if exists(select from subscription_catalog where name=p->>'name' and version=p->>'version' and plan<>p)
 then raise exception 'DefinitionConflict';end if;
 insert into subscription_catalog values(b,p->>'name',p->>'version',p,registered) on conflict do nothing;
 if not exists(select from subscription_catalog c where c.build=b and c.name=p->>'name' and c.version=p->>'version' and c.plan=p and c.targets=registered)
 then raise exception 'DefinitionConflict';end if;
end$$;

-- Writers serialize only within a management scope. Dispatch never takes this lock.
create function subscription_write(op text,j jsonb) returns jsonb language plpgsql
set search_path=pg_catalog,queuecumber,pg_temp as $$
declare ns text:=j->>'namespace'; t text:=j->>'tenant'; k text:=j->>'id';
 s subscriptions; live boolean; changed boolean:=false; advance boolean:=false; rev bigint;
 g bigint:=(j->>'generation')::bigint; cas bigint:=(j->>'expected_revision')::bigint;
 cfg jsonb:=j->'config'; ep jsonb:=cfg->'endpoint'; cred jsonb:=cfg->'credential';
 label text:=j->>'name'; ver text:=j->>'version'; old_name text;
begin
 if (g is not null and op not in ('remove','upsert')) or k is null or k!~'^[A-Za-z0-9_.-]{1,128}$' or g<=0 then raise exception 'InvalidConfiguration';end if;
 select * into s from subscriptions where namespace=ns and tenant=t and id=k for update;
 live:=found and s.desired<>'REMOVED'; old_name:=s.name;
 if cas is not null and cas<>(case when live then s.revision else 0 end) then raise exception 'RevisionConflict';end if;
 if op in ('upsert','remove') and s.generation is not null then
  if g is null or g<s.generation then raise exception 'StaleGeneration';end if;
  if g=s.generation and (case when op='remove' then live else
    not live or (s.name,s.version,s.config) is distinct from (label,ver,cfg) end)
  then raise exception 'GenerationConflict';end if;
 end if;
 advance:=g is not null and g is distinct from s.generation;
 if op='upsert' then
  if live and s.name<>label then raise exception 'DefinitionConflict';end if;
  if not exists(select from subscription_catalog c join deployments d on d.build=c.build
     where d.namespace='cloud' and d.worker_group='cloud' and c.name=label and c.version=ver and c.plan=j->'plan')
  then raise exception 'UnknownDefinition';end if;
  if jsonb_typeof(cfg) is distinct from 'object' or jsonb_typeof(cfg->'metadata') is distinct from 'object'
    or octet_length((cfg->'metadata')::text)>8192 or cfg-'endpoint'-'credential'-'metadata'<>'{}'
    or jsonb_typeof(ep) is distinct from 'object' or ep-'host'-'port'-'virtual_host'-'tls_profile'<>'{}'
    or jsonb_typeof(ep->'host') is distinct from 'string' or ep->>'host'!~'^[^/@?#[:space:]]+$'
    or jsonb_typeof(ep->'port') is distinct from 'number' or (ep->>'port')::integer not between 1 and 65535
    or jsonb_typeof(ep->'virtual_host') is distinct from 'string' or octet_length(ep->>'virtual_host') not between 1 and 255
    or jsonb_typeof(ep->'tls_profile') is distinct from 'string' or ep->>'tls_profile'=''
    or jsonb_typeof(cred) is distinct from 'object' or cred-'kind'-'version'-'id'<>'{}'
    or jsonb_typeof(cred->'version') is distinct from 'string' or cred->>'version'=''
    or (case cred->>'kind'
       when 'ref' then jsonb_typeof(cred->'id') is distinct from 'string' or cred->>'id'=''
       when 'inline' then cred?'id'
       else true end)
  then raise exception 'InvalidConfiguration';end if;
  changed:=not live or (s.version,s.config) is distinct from (ver,cfg);
  if not live then s.incarnation:=gen_random_uuid(); s.desired:='ENABLED'; s.restart_counter:=0; end if;
  if not live or (s.config->'credential',s.config->'endpoint') is distinct from (cfg->'credential',cfg->'endpoint') then
   delete from subscription_secrets where namespace=ns and tenant=t and id=k;
   if cfg#>>'{credential,kind}'='inline' then
    if coalesce(j#>>'{envelope,key_id}','')='' or coalesce(j#>>'{envelope,sealed}','')='' then raise exception 'InvalidConfiguration'; end if;
   end if;
  end if;
  s.name:=label;s.version:=ver;s.config:=cfg;
 elsif op='remove' then
  changed:=live;
  s.name:=coalesce(s.name,'');s.version:=coalesce(s.version,'');s.desired:='REMOVED';s.config:='{}';
  s.incarnation:=coalesce(s.incarnation,gen_random_uuid());s.restart_counter:=coalesce(s.restart_counter,0);
  delete from subscription_secrets where namespace=ns and tenant=t and id=k;
 elsif not live then raise exception 'InvalidState';
 elsif op='restart' then
  if s.desired<>'ENABLED' then raise exception 'InvalidState';end if;
  s.restart_counter:=s.restart_counter+1;changed:=true;
 elsif op in ('pause','resume') then
  changed:=s.desired<>case when op='pause' then 'PAUSED' else 'ENABLED' end;
  s.desired:=case when op='pause' then 'PAUSED' else 'ENABLED' end;
 else raise exception 'InvalidConfiguration';end if;
 s.revision:=coalesce(s.revision,0)+changed::integer;
 s.generation:=coalesce(g,s.generation);
 if changed or advance then
  s.namespace:=ns;s.tenant:=t;s.id:=k;s.updated_at:=clock_timestamp();
  insert into subscriptions select s.* on conflict(namespace,tenant,id) do update set
    name=s.name,version=s.version,incarnation=s.incarnation,config=s.config,revision=s.revision,generation=s.generation,
    restart_counter=s.restart_counter,desired=s.desired,updated_at=s.updated_at;
  if op='upsert' and cfg#>>'{credential,kind}'='inline' then
   insert into subscription_secrets values(ns,t,k,s.incarnation,j#>>'{envelope,key_id}',j#>>'{envelope,sealed}') on conflict do nothing;
  end if;
  if changed then
   insert into subscription_owners(namespace,tenant,id) values(ns,t,k)
   on conflict(namespace,tenant,id,reader_id) do update set state=case when subscription_owners.lease_until>clock_timestamp() then 'STOPPING' else 'STOPPED' end,
      error_kind=null,retry_at=null;
  end if;
  insert into subscription_sets values(ns,t,s.name,1) on conflict(namespace,tenant,name)
     do update set revision=subscription_sets.revision+1;
  if old_name<>s.name then update subscription_sets set revision=revision+1 where namespace=ns and tenant=t and name=old_name;end if;
  perform pg_notify('qc_subscriptions','');
 end if;
 select revision into rev from subscription_sets where namespace=ns and tenant=t and name=s.name;
 return jsonb_build_object('id',k,'revision',s.revision,'generation',s.generation,'changed',changed,'desired_state',s.desired,'set_revision',coalesce(rev,0));
end$$;

create view subscription_public as
 select s.namespace,s.tenant,s.id,s.name,s.version,s.revision,s.generation,s.desired as desired_state,
 s.updated_at,o.session_id as owner,o.epoch,o.applied_revision,o.connected_at,o.reconnects,o.retry_at,
 case when o.state in ('STOPPED','FAILED') then o.state
      when o.lease_until>clock_timestamp() and w.expires_at>clock_timestamp()
       and w.active and o.session_epoch=a.session_epoch and a.build=d.build then o.state
      else 'STOPPED' end as state,
 case when s.desired='ENABLED' and (o.session_id is null or o.lease_until<=clock_timestamp())
 then coalesce(o.error_kind,'awaiting_owner') else o.error_kind end as error_kind
 from subscriptions s join subscription_owners o using(namespace,tenant,id)
 left join worker_sessions w on w.id=o.session_id
 left join subscription_capabilities a on a.session_id=o.session_id
 left join deployments d on d.namespace='cloud' and d.worker_group='cloud'
 where s.desired<>'REMOVED';

create function subscription_control(op text,j jsonb) returns jsonb language plpgsql security definer
set search_path=pg_catalog,queuecumber,pg_temp as $$
declare ns text:=j->>'namespace'; t text:=j->>'tenant'; k text:=j->>'id';
 label text:=j->>'name'; st text:=j->>'state'; lim int:=coalesce((j->>'limit')::int,50);
 cur jsonb; filters jsonb:=jsonb_build_array(ns,t,label,st);
 rid uuid:=(j->>'request_id')::uuid; fp bytea; old subscription_commands;
 safe jsonb:=j-'envelope'; result jsonb; items jsonb; item jsonb; rev bigint;
 created int:=0; updated int:=0; unchanged int:=0; removed int:=0; present boolean;
begin
 if coalesce(ns,'')='' or coalesce(t,'')='' then raise exception 'InvalidConfiguration';end if;
 if op='get' then
  select to_jsonb(p)-'namespace'-'tenant' into result from subscription_public p
   where namespace=ns and tenant=t and id=k;
  return coalesce(result,'{"error":"NotFound"}');
 elsif op='list' then
  if lim not between 1 and 200 then raise exception 'InvalidConfiguration';end if;
  if j->>'cursor' is not null then
   begin
    cur:=convert_from(decode(j->>'cursor','base64'),'UTF8')::jsonb;
   exception when data_exception then raise exception 'InvalidCursor';end;
   if cur->0 is distinct from filters or cur->>1 is null then raise exception 'InvalidCursor';end if;
  end if;
  select coalesce(jsonb_agg(to_jsonb(p)-'namespace'-'tenant' order by p.id),'[]') into items
   from (select * from subscription_public where namespace=ns and tenant=t
    and (label is null or name=label) and (st is null or state=st)
    and id>coalesce(cur->>1,'') order by id limit lim+1) p;
  if label is not null then
   select coalesce(max(revision),0) into rev from subscription_sets where namespace=ns and tenant=t and name=label;
  end if;
  return jsonb_build_object('items',items-lim,'set_revision',rev,'cursor',
   case when jsonb_array_length(items)>lim then
    encode(convert_to(jsonb_build_array(filters,items->(lim-1)->>'id')::text,'UTF8'),'base64') end);
 end if;
 if rid is null then raise exception 'InvalidConfiguration';end if;
 perform 1 from deployments where namespace='cloud' and worker_group='cloud' for share;
 perform pg_advisory_xact_lock(hashtextextended(jsonb_build_array(ns,t)::text,14));
 if op='sync' then
  items:=j->'instances';
  if (j?'remove_missing' and jsonb_typeof(j->'remove_missing')<>'boolean')
    or jsonb_typeof(items) is distinct from 'array' or jsonb_array_length(items)>1000
   or jsonb_array_length(items)<>(select count(distinct value->>'id') from jsonb_array_elements(items))
  then raise exception 'InvalidConfiguration';end if;
  safe:=safe-'instances'||jsonb_build_object('instances',(select jsonb_agg(value-'envelope' order by value->>'id') from jsonb_array_elements(items)));
 end if;
 fp:=sha256(convert_to(jsonb_build_array(op,safe)::text,'UTF8'));
 delete from subscription_commands where ctid in (select ctid from subscription_commands where expires_at<=clock_timestamp()
  order by expires_at limit 64 for update skip locked);
 select * into old from subscription_commands where namespace=ns and tenant=t and request_id=rid;
 if found then
  if old.fingerprint<>fp then raise exception 'RequestConflict';end if;
  return old.result;
 end if;
 if op='sync' then
  if not exists(select from subscription_catalog c join deployments d using(build)
    where d.namespace='cloud' and d.worker_group='cloud' and c.name=label and c.plan=j->'plan')
  then raise exception 'UnknownDefinition';end if;
  select coalesce(max(revision),0) into rev from subscription_sets where namespace=ns and tenant=t and name=label;
  if ((j->>'remove_missing')::boolean or j->>'expected_set_revision' is not null)
    and rev is distinct from (j->>'expected_set_revision')::bigint then raise exception 'RevisionConflict';end if;
  for item in select value from jsonb_array_elements(items) loop
   if item-'id'-'config'-'generation'-'expected_revision'-'envelope'<>'{}' then raise exception 'InvalidConfiguration';end if;
   present:=exists(select from subscriptions where namespace=ns and tenant=t and id=item->>'id' and desired<>'REMOVED');
   result:=subscription_write('upsert',(j-'instances')||item);
   if not present then created:=created+1;
   elsif (result->>'changed')::boolean then updated:=updated+1;
   else unchanged:=unchanged+1;end if;
  end loop;
  if (j->>'remove_missing')::boolean then
   for k in select id from subscriptions where namespace=ns and tenant=t and name=label and desired<>'REMOVED'
     and not exists(select from jsonb_array_elements(items) i where i->>'id'=subscriptions.id)
   loop
    perform subscription_write('remove',jsonb_build_object('namespace',ns,'tenant',t,'id',k));
    removed:=removed+1;
   end loop;
  end if;
  select coalesce(max(revision),0) into rev from subscription_sets where namespace=ns and tenant=t and name=label;
  result:=jsonb_build_object('set_revision',rev,'created',created,'updated',updated,'unchanged',unchanged,'removed',removed);
 else
  result:=subscription_write(op,j);
 end if;
 insert into subscription_commands(namespace,tenant,request_id,fingerprint,result) values(ns,t,rid,fp,result);
 return result;
exception when raise_exception then return jsonb_build_object('error',SQLERRM);
 when data_exception then return '{"error":"InvalidConfiguration"}';
end$$;
revoke all on function subscription_write(text,jsonb),subscription_control(text,jsonb),publish_subscription(text,jsonb,jsonb) from public;


-- A subscription worker is trusted to resolve only the bindings in its local policy.
-- Only a single matching rule can grant targets. A more specific ID wins
-- within the same endpoint and credential. The worker rejects tied rules.
create function subscription_scope(c subscription_capabilities,s subscriptions) returns jsonb
language sql stable set search_path=pg_catalog,queuecumber,pg_temp as $$
 select scope from jsonb_array_elements(c.scopes) scope
 where scope->>'namespace'=s.namespace and scope->>'tenant'=s.tenant
 and scope->>'name'=s.name and scope->>'id' in ('*',s.id)
 and coalesce(scope->>'queue','default')=c.queue
 and scope->'endpoint'=s.config->'endpoint'
 and case s.config#>>'{credential,kind}'
   when 'ref' then scope->>'secret_id'=s.config#>>'{credential,id}'
   when 'inline' then scope->'inline'='true'::jsonb
   else false end
 and c.plans @> jsonb_build_array(jsonb_build_object('name',s.name,'version',s.version))
 order by (scope->>'id'=s.id) desc limit 1
$$;
create function subscription_session_guard() returns trigger language plpgsql security definer
set search_path=pg_catalog,queuecumber,pg_temp as $$
begin
 if new.mode='DRAINED' and old.mode<>'DRAINED' and exists(
  select from subscription_owners where session_id=new.id and lease_until>clock_timestamp())
 then raise exception 'session still busy';end if;
 if old.expires_at<=clock_timestamp() and new.expires_at>old.expires_at then
  update subscription_capabilities set session_epoch=session_epoch+1 where session_id=new.id;
  update subscription_owners set lease_until=clock_timestamp(),state='STOPPED' where session_id=new.id;
  if found then perform pg_notify('qc_subscriptions','');end if;
 end if;
 return new;
end$$;
create trigger subscription_session_guard before update of expires_at,mode on worker_sessions
 for each row when (new.mode='DRAINED' or old.expires_at<=clock_timestamp()) execute function subscription_session_guard();

create function subscription_activate() returns trigger language plpgsql security definer
set search_path=pg_catalog,queuecumber,pg_temp as $$
begin
 if exists(select from subscriptions s where s.desired='ENABLED' and not exists(
   select from subscription_capabilities c join worker_sessions w on w.id=c.session_id
    join subscription_catalog p on p.build=c.build and p.name=s.name and p.version=s.version
   where w.mode='SERVING' and w.active and w.ready and w.expires_at>clock_timestamp()
    and c.build=new.build and c.queue=w.queue and w.build=c.build and subscription_scope(c,s) is not null))
 then raise exception 'no ready subscription capacity';end if;
 perform pg_notify('qc_subscriptions','');
 return new;
end$$;
create trigger subscription_activate before update of build on deployments
 for each row when (new.namespace='cloud' and new.worker_group='cloud' and new.build<>old.build)
 execute function subscription_activate();

create function subscription_token(o subscription_owners) returns jsonb language sql immutable as $$
 select jsonb_build_object('namespace',o.namespace,'tenant',o.tenant,'id',o.id,'reader_id',o.reader_id,
 'incarnation',o.incarnation,'epoch',o.epoch,'session',o.session_id,'session_epoch',o.session_epoch,
 'assignment_id',o.assignment_id,'revision',o.assigned_revision)
$$;

-- One small hint on a capable worker's ordinary scheduler scan. Empty registries
-- require neither polling connections nor registry calls. NOTIFY is a fast path.
create function subscription_hint() returns text language sql security definer
set search_path=pg_catalog,queuecumber,pg_temp as $$
 select (select coalesce(sum(revision),0)::text from subscription_sets)||':'||
  (select count(*) from subscription_owners where lease_until<=statement_timestamp() and session_id is not null)
$$;

create function subscription_worker(op text,j jsonb) returns jsonb language plpgsql security definer
set search_path=pg_catalog,queuecumber,pg_temp as $$
declare sid uuid:=(j->>'session')::uuid; w worker_sessions; a subscription_capabilities; active_build text;
 token jsonb:=j->'token'; o subscription_owners; s subscriptions; answer jsonb:='[]'; available int;
 st text:=j->>'state'; renewed uuid; verified jsonb;
begin
 select build into active_build from deployments where namespace='cloud' and worker_group='cloud' for share;
 select * into w from worker_sessions where id=sid for share;
 if not found then return 'false';end if;
 if op='register' then
  if w.build is distinct from j->>'build' or w.queue is distinct from j->>'queue'
   or not w.active or w.mode<>'SERVING' or w.expires_at<=clock_timestamp()
   or w.manifest is distinct from (select jsonb_object_agg(name,registration_id) from catalog)
   or coalesce(jsonb_array_length(j->'plans'),0)=0
   or exists(select from jsonb_array_elements(j->'plans') p where not exists(
     select from subscription_catalog cat where cat.build=w.build and cat.plan=p))
  then return '{"ok":false}';end if;
  -- Keep only identities once the full plans match the published catalog.
  select jsonb_agg(jsonb_build_object('name',p->'name','version',p->'version') order by p->>'name',p->>'version')
    into verified from jsonb_array_elements(j->'plans') p;
  insert into subscription_capabilities(session_id,build,queue,plans,capacity,role,drivers,scopes)
   values(sid,w.build,w.queue,verified,(j->>'capacity')::int,j->>'role','{"rabbitmq":1,"ir":1}',j->'scopes')
   on conflict do nothing;
  return jsonb_build_object('ok',exists(select from subscription_capabilities c where c.session_id=sid
     and c.plans=verified and c.scopes=j->'scopes'
     and c.build=w.build and c.queue=w.queue and c.capacity=(j->>'capacity')::int and c.role=j->>'role'));
 end if;
 if op='release' then
  update subscription_owners x set session_id=null,lease_until=null,assignment_id=null,state='STOPPED'
    where x.session_id=sid and x.assignment_id=(token->>'assignment_id')::uuid and subscription_token(x)=token;
  if not found then return 'false';end if;
  perform pg_notify('qc_subscriptions','');
  return 'true';
 end if;
 if op='claim' then
  select * into a from subscription_capabilities where session_id=sid for update;
 else
  select * into a from subscription_capabilities where session_id=sid for share;
 end if;
 if a.session_id is null or w.build<>active_build or a.queue<>w.queue or a.build<>w.build
   or w.expires_at<=clock_timestamp() or (not(w.active and w.ready and w.mode='SERVING')
   and not (w.mode='DRAINING' and op='renew')) then
  return case when op in ('claim','renew') then '[]'::jsonb else 'false'::jsonb end;
 end if;
 if op='renew' then
  if jsonb_array_length(j->'tokens')>128 then raise exception 'too many tokens';end if;
  for renewed in
   update subscription_owners x set lease_until=clock_timestamp()+interval '30s'
    from jsonb_array_elements(j->'tokens') tok join subscriptions y
    on (tok->>'namespace',tok->>'tenant',tok->>'id')=(y.namespace,y.tenant,y.id)
    where (x.namespace,x.tenant,x.id)=(y.namespace,y.tenant,y.id)
    and x.session_id=sid and x.session_epoch=a.session_epoch and x.incarnation=y.incarnation
    and x.assigned_revision=y.revision and y.desired='ENABLED' and subscription_token(x)=tok
    and x.lease_until>clock_timestamp() and w.expires_at>clock_timestamp()
    returning x.assignment_id
  loop answer:=answer||to_jsonb(renewed);end loop;
  return answer;
 elsif op='claim' then
  select a.capacity-count(*) into available from subscription_owners
    where session_id=sid and lease_until>clock_timestamp();
  for s in select y.* from subscriptions y join subscription_owners x using(namespace,tenant,id)
   where y.desired='ENABLED' and x.state<>'FAILED'
     and (x.session_id=sid or x.session_id is null or x.lease_until<=clock_timestamp())
     and subscription_scope(a,y) is not null
     and (x.session_id=sid or available>0)
   order by (x.session_id=sid) desc nulls last,x.lease_until nulls first,y.id
   limit a.capacity for update of y,x skip locked
  loop
   select * into o from subscription_owners where (namespace,tenant,id)=(s.namespace,s.tenant,s.id);
   if o.session_id is distinct from sid or o.lease_until<=clock_timestamp() then
    if available<=0 then continue;end if;
    available:=available-1;
   end if;
   if o.session_id is distinct from sid or o.lease_until<=clock_timestamp() or o.session_epoch<>a.session_epoch
      or o.assigned_revision<>s.revision or o.incarnation<>s.incarnation then
    update subscription_owners set epoch=epoch+1,session_id=sid,session_epoch=a.session_epoch,
     assignment_id=gen_random_uuid(),assigned_revision=s.revision,incarnation=s.incarnation,
     lease_until=clock_timestamp()+interval '30s',state='STARTING',error_kind=null,retry_at=null
     where (namespace,tenant,id)=(s.namespace,s.tenant,s.id) returning * into o;
   elsif coalesce(j->'known','[]') ? o.assignment_id::text then continue;
   else
    -- A claim response can be lost. Re-read the same token only if still valid.
    update subscription_owners set lease_until=clock_timestamp()+interval '30s'
     where assignment_id=o.assignment_id and lease_until>clock_timestamp();
    if not found then continue;end if;
   end if;
   answer:=answer||jsonb_build_array(jsonb_build_object('token',subscription_token(o),
     'binding',subscription_scope(a,s)->'index',
     'config',s.config,'name',s.name,'version',s.version,'restart',s.restart_counter,
     'envelope',(select jsonb_build_object('key_id',key_id,'sealed',sealed) from subscription_secrets
        where (namespace,tenant,id,incarnation)=(s.namespace,s.tenant,s.id,s.incarnation))));
  end loop;
  return answer;
 elsif op='status' then
  if st not in ('STARTING','RUNNING','RECONNECTING','FAILED') or
   coalesce(j->>'error','')!~'^[a-zA-Z_]{0,40}$' then return 'false';end if;
  select * into s from subscriptions where (namespace,tenant,id)=(token->>'namespace',token->>'tenant',token->>'id') for share;
  if not found or s.desired<>'ENABLED' then return 'false';end if;
  update subscription_owners x set state=st,error_kind=j->>'error',
    applied_revision=case when st='RUNNING' then s.revision else applied_revision end,
    connected_at=case when st='RUNNING' and coalesce((j->>'opened')::boolean,true) then clock_timestamp() else connected_at end,
    retry_at=case when st='RECONNECTING' then clock_timestamp()+(j->>'delay_ms')::int*interval '1ms' end,
    channel_generation=channel_generation+(st='RUNNING' and coalesce((j->>'opened')::boolean,true))::int,
    reconnects=reconnects+(st='RECONNECTING')::int,
    session_id=case when st<>'FAILED' then sid end,
    lease_until=case when st<>'FAILED' then lease_until end
   where (x.namespace,x.tenant,x.id)=(s.namespace,s.tenant,s.id)
    and x.session_id=sid and x.session_epoch=a.session_epoch and x.assigned_revision=s.revision
    and x.incarnation=s.incarnation and subscription_token(x)=token and x.lease_until>clock_timestamp();
  return to_jsonb(found);
 end if;
 raise exception 'unknown reader operation';
end$$;


create function subscription_dispatch(token jsonb,msg jsonb) returns jsonb language plpgsql security definer
set search_path=pg_catalog,queuecumber,pg_temp as $$
declare w worker_sessions; a subscription_capabilities; s subscriptions; o subscription_owners;
 sid uuid:=(token->>'session')::uuid; active_build text; allowed jsonb; receiver uuid; target text;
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
 allowed:=subscription_scope(a,s)->'targets';
 j:=jsonb_build_object('namespace',s.namespace,'tenant',s.tenant,'id',msg->'signal_id','schema',typ,'value',msg->'payload');
 if msg?'run_id' then
  select run_id,workflow into receiver,target from runs where run_id=(msg->>'run_id')::uuid and namespace=s.namespace and tenant=s.tenant;
 else
  j:=j||jsonb_build_object('workflow_id',msg->'workflow_id','expected_run_id',msg->'expected_run_id');
  begin
   select recipient,handler into strict receiver,target from workflow_targets(j);
  exception when too_many_rows then return '"ambiguous"';when no_data_found then return '"missing"';end;
 end if;
 if receiver is null then return '"missing"';end if;
 if not coalesce(allowed ? target,false) or not exists(select from subscription_catalog p join catalog c on c.name=target
    where p.build=a.build and p.name=s.name and p.version=s.version
    and p.targets->target->>'registration'=c.registration_id
    and p.targets->target->'signals'->typ=p.plan->'schemas'->typ)
 then return '"denied"';end if;
 if msg?'run_id' then
  return apply('signal',j||jsonb_build_object('run',receiver));
 end if;
 return route_signal(j||jsonb_build_object('authorized_run',receiver));
exception when raise_exception then
 if SQLERRM='signal conflict' then return '"conflict"';end if;
 if SQLERRM='invalid signal' then return '"unavailable"';end if;
 raise;
end$$;

revoke all on function subscription_dispatch(jsonb,jsonb),subscription_worker(text,jsonb),
 subscription_scope(subscription_capabilities,subscriptions),subscription_token(subscription_owners),
 subscription_session_guard(),subscription_activate(),subscription_hint() from public;
