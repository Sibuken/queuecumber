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
   when 'inline' then scope->'inline'='true'::jsonb
   else false end
 and c.plans @> jsonb_build_array(jsonb_build_object('name',s.name,'version',s.version))
 order by (scope->>'id'=s.id) desc limit 1
$$;

-- Piggyback on the scheduler scan. A clean release has a NULL lease.
-- Read the count even if no registry revision has changed since the last scan.
create function subscription_snapshot() returns table(revision text,awaiting_owner bigint)
language sql stable security definer set search_path=pg_catalog,queuecumber,pg_temp as $$
 select (select coalesce(sum(revision),0)::text from subscription_sets), count(*)
 from subscription_owners o join subscriptions s using(namespace,tenant,id)
 where s.desired='ENABLED' and o.state<>'FAILED'
   and (o.session_id is null or o.lease_until<=statement_timestamp())
$$;
revoke all on function subscription_snapshot() from public;

-- Check both coverage and total eligible capacity. Count each ready session
-- once. This is a necessary bound, not a solver for overlapping policies.
create or replace function subscription_activate() returns trigger language plpgsql security definer
set search_path=pg_catalog,queuecumber,pg_temp as $$
declare sufficient boolean;
begin
 with ready as (
   select c as capability, c.capacity
   from subscription_capabilities c join worker_sessions w on w.id=c.session_id
   where w.mode='SERVING' and w.active and w.ready and w.expires_at>statement_timestamp()
     and c.build=new.build and c.queue=w.queue and w.build=c.build
 ), enabled as (
   select s as item from subscriptions s where s.desired='ENABLED'
 )
 select not exists(
   select from enabled e where not exists(
     select from subscription_catalog p where p.build=new.build
       and p.name=(e.item).name and p.version=(e.item).version)
   or not exists(select from ready r where subscription_scope(r.capability,e.item) is not null)
 ) and (select count(*) from enabled)<=(
   select coalesce(sum(r.capacity),0) from ready r where exists(
     select from enabled e where subscription_scope(r.capability,e.item) is not null)
 ) into sufficient;
 if not sufficient then raise exception 'no ready subscription capacity';end if;
 perform pg_notify('qc_subscriptions','');
 return new;
end$$;
