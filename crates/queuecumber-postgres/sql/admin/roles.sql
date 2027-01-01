-- Run as schema owner after migration. Provision login membership separately.
do $$begin
 if not exists(select from pg_roles where rolname='qc_worker') then create role qc_worker nologin; end if;
end$$;
set search_path=queuecumber,pg_catalog;
grant usage on schema queuecumber to qc_worker;
grant usage on all sequences in schema queuecumber to qc_worker;
grant select on catalog,schema_version,retention,routes,rate_policies,schedule_catalog,destinations to qc_worker;
grant select on log_storage to qc_worker;
grant select,update on log_usage,log_pressure,deployments to qc_worker;
grant select,insert,update,delete on worker_sessions,request_keys,runs,steps,commands,attempts,history,timers,command_receipts,conflicts,children,signals,signal_receipts,compensations,reruns,rerun_positions,quotas,reservations,turns,buckets,permits,permit_requests,schedules,schedule_slots,graph_nodes,log_buffers,outbox to qc_worker;
do $$begin
 if not exists(select from pg_roles where rolname='qc_watcher') then create role qc_watcher nologin; end if;
end$$;
grant usage on schema queuecumber to qc_watcher;
grant select on deployments,commands,runs,routes,steps,timers,schedules,attempts,quotas,reservations to qc_watcher;
grant select,insert,update on watchers to qc_watcher;

-- Only trusted services may act on behalf of tenants. The worker can obtain a
-- sealed value through an assignment but has no table grant on credentials.
do $$begin
 if not exists(select from pg_roles where rolname='qc_subscription_admin') then
  create role qc_subscription_admin nologin;
 end if;
end$$;
grant usage on schema queuecumber to qc_subscription_admin;
grant execute on function subscription_control(text,jsonb),subscription_validate(jsonb) to qc_subscription_admin;
grant execute on function subscription_worker(text,jsonb),subscription_hint(),subscription_snapshot(),subscription_dispatch(jsonb,jsonb) to qc_worker;

-- Do not grant the operator role to workers or tenant-facing services.
do $$begin
 if not exists(select from pg_roles where rolname='qc_policy_operator') then
  create role qc_policy_operator nologin;
 end if;
end$$;
grant usage on schema queuecumber to qc_policy_operator;
grant execute on function subscription_policy_request(text[],jsonb),subscription_policy_status(text[]) to qc_policy_operator;
