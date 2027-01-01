-- eligible_at can change when a run is resumed. Freeze its existing value for
-- old rows and stamp new submissions independently of scheduling and execution.
alter table runs add column submitted_at timestamptz;
alter table runs alter column submitted_at set default clock_timestamp();
update runs set submitted_at=coalesce(eligible_at,started_at,closed_at,'epoch'::timestamptz);
alter table runs alter column submitted_at set not null;
-- As in V13, addresses can exceed a btree entry. The SDK also checks equality.
create index runs_by_address on runs
 (namespace,tenant,hashtextextended(workflow_id,0),submitted_at desc,run_id desc);
create index request_keys_by_run on request_keys(namespace,tenant,run_id);

-- The operator authorizes a projection. Only a matching local file may enable
-- its grants. Neither a disconnect nor a fresh session resets the high-water mark.
create table subscription_policies (
 replica text primary key check(replica ~ '^[A-Za-z0-9_.-]{1,128}$'),
 requested bigint not null check(requested>0),
 digest text not null check(digest ~ '^[a-f0-9]{64}$'),
 scopes jsonb not null check(jsonb_typeof(scopes)='array'),
 session_id uuid unique,
 installed bigint,
 applied bigint,
 rejection text
);

-- The capability row is also the lock taken by dispatch, claim and renew.
-- Retain only owned connections with every old permission still granted.
-- Keep the old target sets until local installation authorizes additions.
-- A wildcard must never rescue a revoked exact selector.
create function subscription_restrict(sid uuid, proposed jsonb) returns void
language plpgsql set search_path=pg_catalog,queuecumber,pg_temp as $$
declare a subscription_capabilities; candidate subscription_capabilities; s subscriptions;
 previous jsonb; next_scope jsonb; keep jsonb:='[]'; label text;
begin
 select * into a from subscription_capabilities where session_id=sid for update;
 if not found then return; end if;
 candidate:=a;
 candidate.scopes:=proposed;
 for s in select y.* from subscriptions y join subscription_owners o using(namespace,tenant,id)
    where o.session_id=sid order by y.namespace,y.tenant,y.id for update of o
 loop
   previous:=subscription_scope(a,s);
   next_scope:=subscription_scope(candidate,s);
   label:=s.config#>>'{credential,version}';
   if previous is not null and next_scope is not null
      and previous - '{index,versions,files,id,targets,start_targets}'::text[]
         = next_scope - '{index,versions,files,id,targets,start_targets}'::text[]
      and (next_scope->'targets') @> (previous->'targets')
      and (next_scope->'start_targets') @> (previous->'start_targets')
      and (previous->'files'->label) is not distinct from (next_scope->'files'->label) then
     keep:=keep||jsonb_build_array(previous||jsonb_build_object(
       'id',s.id,'versions',jsonb_build_array(label),
       'inline',s.config#>>'{credential,kind}'='inline',
       'secret_id',s.config#>>'{credential,id}'));
   else
     update subscription_owners set session_id=null,lease_until=null,assignment_id=null,
        state='STOPPED',error_kind=null,retry_at=null
       where (namespace,tenant,id)=(s.namespace,s.tenant,s.id) and session_id=sid;
   end if;
 end loop;
 update subscription_capabilities set scopes=keep where session_id=sid;
end$$;

create function subscription_policy_request(ids text[], doc jsonb) returns jsonb
language plpgsql security definer set search_path=pg_catalog,queuecumber,pg_temp as $$
declare r text; p subscription_policies; v bigint:=(doc->>'version')::bigint; changed boolean:=false;
begin
 if coalesce(cardinality(ids),0)=0 or v is null or v<1 or doc->>'digest' is null
    or jsonb_typeof(doc->'scopes') is distinct from 'array' then
   return '{"ok":false,"error":"invalid_policy"}'; end if;
 -- Serialize only registration and operator updates. Never on event delivery.
 perform pg_advisory_xact_lock(17439001,20);
 if not exists(select from subscription_policies) then
   if exists(select from subscription_capabilities c join worker_sessions w on w.id=c.session_id
       where (w.active or w.mode='DRAINING') and w.expires_at>clock_timestamp()) then
     return '{"ok":false,"error":"unmanaged_workers"}';end if;
   -- An expired legacy session must not resurrect its unmanaged scopes.
   perform subscription_restrict(c.session_id,'[]') from subscription_capabilities c;
 end if;
 -- Validate the complete target set before changing a single grant.
 for p in select * from subscription_policies where replica=any(ids) order by replica for update loop
   if p.requested>v then return '{"ok":false,"error":"stale_version"}';end if;
   if p.requested=v and (p.digest<>doc->>'digest' or p.scopes<>doc->'scopes') then
     return '{"ok":false,"error":"version_conflict"}';end if;
 end loop;
 for r in select distinct unnest(ids) order by 1 loop
   insert into subscription_policies as x(replica,requested,digest,scopes)
    values(r,v,doc->>'digest',doc->'scopes') on conflict(replica) do update
      set requested=v,digest=excluded.digest,scopes=excluded.scopes,rejection=null
      where x.requested<v returning * into p;
   if found then
     changed:=true;
     perform subscription_restrict(p.session_id,p.scopes);
   end if;
 end loop;
 if changed then perform pg_notify('qc_subscriptions',''); end if;
 return jsonb_build_object('ok',true,'changed',changed,'requested',v);
end$$;

create function subscription_policy_status(ids text[]) returns jsonb
language sql stable security definer set search_path=pg_catalog,queuecumber,pg_temp as $$
 with report as (
   select r.replica,p.requested,p.applied,p.rejection,
     coalesce(w.active and w.ready and w.mode='SERVING' and w.expires_at>statement_timestamp()
       and c.session_id is not null,false) as online,
     coalesce(p.installed=p.requested and p.applied=p.requested and p.rejection is null,false) as current
   from (select distinct unnest(ids) as replica) r left join subscription_policies p using(replica)
   left join worker_sessions w on w.id=p.session_id
   left join subscription_capabilities c on c.session_id=p.session_id
 )
 select jsonb_build_object('ok',true,'complete',coalesce(bool_and(online and current),false),
   'replicas',coalesce(jsonb_agg(jsonb_build_object(
     'replica',replica,'requested',requested,'applied',applied,'online',online,
     'confirmed',online and current,'error',case when not online then 'offline'
      when rejection is not null then rejection when not current then 'pending' end) order by replica),'[]'))
 from report
$$;

-- Preserve V17's hot path and the V18 transaction fence. Keep the original
-- implementation private, including on installations with existing worker grants.
alter function subscription_worker(text,jsonb) rename to subscription_worker_v17;
create function subscription_worker(op text,j jsonb) returns jsonb
language plpgsql security definer set search_path=pg_catalog,queuecumber,pg_temp as $$
declare sid uuid:=(j->>'session')::uuid; p subscription_policies;
 reason text; result jsonb; v bigint; replica_id text:=j->>'replica';
begin
 if op not in ('register','policy_install','policy_confirm','policy_error') then
   return subscription_worker_v17(op,j);
 end if;
 if op='register' then
   perform pg_advisory_xact_lock_shared(17439001,20);
   if replica_id is null and not exists(select from subscription_policies) then
     return subscription_worker_v17(op,j);
   end if;
 end if;
 select * into p from subscription_policies where replica=replica_id for update;
 if not found or (op<>'register' and p.session_id is distinct from sid) then
   return '{"ok":false,"error":"unregistered"}';end if;
 v:=(j->>'version')::bigint;
 if op='policy_error' then
   reason:=case when j->>'error'='provider_unavailable' then 'provider_unavailable' else 'invalid_policy' end;
 elsif v<p.requested then reason:='stale_version';
 elsif v>p.requested then reason:='not_requested';
 elsif v is null or p.digest is distinct from j->>'digest' or
     (op<>'policy_confirm' and p.scopes is distinct from j->'scopes') then reason:='version_conflict';
 end if;
 if reason is not null then
   if op<>'register' and p.rejection is distinct from reason then
     update subscription_policies set rejection=reason where replica=replica_id;
   end if;
   return jsonb_build_object('ok',false,'error',reason);
 end if;
 if op='register' then
   if p.session_id is distinct from sid and exists(select from worker_sessions
      where id=p.session_id and active and expires_at>clock_timestamp()) then
     return '{"ok":false,"error":"replica_in_use"}';end if;
   result:=subscription_worker_v17(op,j);
   if result->'ok'='true' and p.session_id is distinct from sid then
     -- Expired sessions cannot recover their former assignment on reconnect.
     perform subscription_restrict(p.session_id,'[]');
     update subscription_policies set session_id=sid,installed=v,applied=null,rejection=null
       where replica=replica_id and session_id is distinct from sid;
   end if;
   return result||'{"managed":true}'::jsonb;
 end if;
 if not exists(select from worker_sessions where id=sid and active and mode='SERVING'
              and expires_at>clock_timestamp() for share) then return '{"ok":false}';end if;
 if op='policy_install' and p.installed is distinct from v then
   update subscription_capabilities set scopes=p.scopes where session_id=sid;
   if not found then return '{"ok":false}';end if;
   update subscription_policies set installed=v,rejection=null where replica=replica_id;
   perform pg_notify('qc_subscriptions','');
 elsif op='policy_confirm' then
   if p.installed is distinct from v or not exists(select from subscription_capabilities
     where session_id=sid and scopes=p.scopes) then return '{"ok":false}';end if;
   update subscription_policies set applied=v,rejection=null where replica=replica_id
     and (applied is distinct from v or rejection is not null);
 end if;
 return jsonb_build_object('ok',true,'version',v);
end$$;

revoke all on function subscription_worker(text,jsonb),subscription_worker_v17(text,jsonb),
 subscription_restrict(uuid,jsonb),subscription_policy_request(text[],jsonb),
 subscription_policy_status(text[]) from public;
-- A rename preserves the original ACL. Move direct grants too, otherwise a
-- custom login could bypass the registration fence by calling the old name.
do $$
declare grantee_name name;
begin
 for grantee_name in
   select distinct r.rolname from pg_proc f cross join lateral aclexplode(f.proacl) acl
     join pg_roles r on r.oid=acl.grantee
    where f.oid='subscription_worker_v17(text,jsonb)'::regprocedure
      and acl.grantee<>f.proowner
 loop
   execute format('revoke all on function subscription_worker_v17(text,jsonb) from %I cascade',grantee_name);
   execute format('grant execute on function subscription_worker(text,jsonb) to %I',grantee_name);
 end loop;
end$$;
