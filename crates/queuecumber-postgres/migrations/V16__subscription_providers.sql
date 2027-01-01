-- Provider identity participates in authorization, revision and generation checks.
-- Only the public selector is persisted. The application owns the credential.
create or replace function subscription_write(op text,j jsonb) returns jsonb language plpgsql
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
    or jsonb_typeof(cred) is distinct from 'object' or cred-'kind'-'version'-'id'-'provider'<>'{}'
    or (cred?'provider' and (cred->>'kind'<>'ref' or jsonb_typeof(cred->'provider')<>'string'
        or cred->>'provider'!~'^[A-Za-z0-9_.-]{1,128}$'))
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

-- Match the credential version *after* choosing a binding. A wildcard must
-- never grant a version that the winning exact binding does not authorize.
create or replace function subscription_scope(c subscription_capabilities,s subscriptions)
returns jsonb language sql stable set search_path=pg_catalog,queuecumber,pg_temp as $$
 select case when s.config#>>'{credential,kind}'='inline'
                or (scope->'versions') ? (s.config#>>'{credential,version}')
             then scope end
 from jsonb_array_elements(c.scopes) scope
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
