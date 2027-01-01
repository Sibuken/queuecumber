-- Preserve V14's worker API and grants. Only renew changes.
create or replace function subscription_worker(op text,j jsonb) returns jsonb language plpgsql security definer
set search_path=pg_catalog,queuecumber,pg_temp as $$
declare sid uuid:=(j->>'session')::uuid; w worker_sessions; a subscription_capabilities; active_build text;
 token jsonb:=j->'token'; o subscription_owners; s subscriptions; answer jsonb:='[]'; available int;
 st text:=j->>'state'; renewed uuid; due uuid[]; cutoff timestamptz; verified jsonb;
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
  -- Keep the five-second authority check independent of physical writes.
  -- Lock before checking the remaining lifetime, including after a lock wait.
  -- Fresh leases cover the worker's 14s local deadline plus a 2s margin.
  cutoff:=clock_timestamp()+interval '16s';
  select coalesce(jsonb_agg(assignment_id) filter (where lease_until>cutoff),'[]'),
         array_agg(assignment_id) filter (where lease_until<=cutoff)
    into answer,due
    from (
     select x.assignment_id,x.lease_until
       from subscription_owners x join subscriptions y using(namespace,tenant,id)
       join (select distinct value as tok from jsonb_array_elements(j->'tokens')) tokens
         on (tok->>'namespace',tok->>'tenant',tok->>'id')=(y.namespace,y.tenant,y.id)
      where x.session_id=sid and x.session_epoch=a.session_epoch and x.incarnation=y.incarnation
        and x.assigned_revision=y.revision and y.desired='ENABLED' and subscription_token(x)=tok
      for no key update of x
    ) owned
    where lease_until>clock_timestamp() and w.expires_at>clock_timestamp();

  if due is not null then
   -- A short lease may expire while waiting on another row in this batch.
   for renewed in
    update subscription_owners x set lease_until=clock_timestamp()+interval '30s'
     where x.session_id=sid and x.assignment_id=any(due)
       and x.lease_until>clock_timestamp() and w.expires_at>clock_timestamp()
     returning x.assignment_id
   loop answer:=answer||to_jsonb(renewed);end loop;
  end if;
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
