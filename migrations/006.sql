set local search_path=queuecumber,public;
alter table attempts add column if not exists began_at timestamptz,
 add column if not exists ended_at timestamptz,
 add column if not exists trace_id text generated always as (replace(attempt_id::text,'-','')) stored;
alter table attempts alter column began_at set default clock_timestamp();
alter table commands add column if not exists queued_at timestamptz;
alter table commands alter column queued_at set default clock_timestamp();
alter table worker_sessions add column if not exists draining_at timestamptz;
create index if not exists attempt_timeline on attempts(run_id,began_at);
create or replace function attempt_stop() returns trigger language plpgsql as $$
begin
 if new.state<>'RUNNING' and new.ended_at is null then new.ended_at=clock_timestamp(); end if;
 return new;
end$$;
create or replace trigger attempt_stop before update of state or insert on attempts
 for each row execute function attempt_stop();
create or replace function drain_start() returns trigger language plpgsql as $$
begin
 if new.mode='DRAINING' and old.mode='SERVING' then new.draining_at=clock_timestamp(); end if;
 return new;
end$$;
create or replace trigger drain_start before update of mode on worker_sessions
 for each row execute function drain_start();

create table if not exists retention(
 singleton boolean primary key default true check(singleton),
 success interval not null default '7 days',failure interval not null default '30 days',
 logs interval not null default '3 days',audit_ttl interval not null default '365 days',
 receipt_ttl interval not null default '90 days',
 check (least(success,failure,logs,receipt_ttl)>interval '0' and audit_ttl>=receipt_ttl));
insert into retention default values on conflict do nothing;
alter table runs add column if not exists purged_at timestamptz;
create index if not exists cleanup_due on runs(closed_at,run_id) where purged_at is null and closed_at is not null;
create or replace function cleanup(t timestamptz, batch int) returns int language plpgsql
set search_path=queuecumber,pg_catalog as $$
declare policy retention; r uuid; n int:=0;
begin
 if batch is null or batch not between 1 and 500 then raise exception 'invalid cleanup batch'; end if;
 select * into strict policy from retention;
 for r in select x.run_id from runs x where x.purged_at is null and x.closed_at is not null
 and x.closed_at<=t-case when x.status in ('FAILED','TIMED_OUT') then policy.failure else policy.success end
 and not exists(select from children c join runs p on p.run_id=c.parent where c.child=x.run_id and (p.closed_at is null or c.outcome is null))
 and not exists(select from compensations where run_id=x.run_id and state not in ('DONE','DISMISSED'))
 and not exists(select from steps where run_id=x.run_id and state='NEEDS_REVIEW')
 and not exists(select from attempts where run_id=x.run_id and state='RUNNING')
 order by x.closed_at,x.run_id limit batch for update of x skip locked loop
  delete from history where run_id=r;
  delete from graph_nodes where run_id=r;
  update runs set purged_at=t where run_id=r;
  n:=n+1;
 end loop;
 delete from log_buffers where attempt_id in (select l.attempt_id from log_buffers l join attempts a using(attempt_id)
 where a.ended_at<=t-policy.logs or l.expires_at<=t limit batch for update of l skip locked);
 delete from request_keys where ctid in(select ctid from request_keys where expires_at<=t limit batch for update skip locked);
 delete from receipts where ctid in (select k.ctid from receipts k join management_audit m using(command_id)
 where m.at<=t-policy.receipt_ttl limit batch for update of k skip locked);
 delete from management_audit where command_id in (select m.command_id from management_audit m where at<=t-policy.audit_ttl
 and not exists(select from receipts where command_id=m.command_id) limit batch for update skip locked);
 delete from audit where decision in(select a.decision from audit a join runs x using(run_id)
 where a.at<=t-policy.audit_ttl and x.purged_at is not null limit batch for update of a skip locked);
 return n;
end$$;

create or replace function monitoring() returns jsonb language sql set search_path=queuecumber,pg_catalog as $$
 select jsonb_build_object(
 'queue_depth',(select count(*) from commands where state='READY' and due_at<=now()),
 'queue_age_seconds',(select greatest(0,extract(epoch from now()-min(due_at))) from commands where state='READY' and due_at<=now()),
 'dispatch_seconds',(select greatest(0,max(extract(epoch from a.began_at-q.due_at))) from attempts a join commands q using(command_id) where a.began_at>now()-interval '5 minutes'),
 'timer_lag_seconds',(select greatest(0,extract(epoch from now()-min(due_at))) from timers where state='ARMED'),
 'leases',(select count(*) from attempts where state='RUNNING'),
 'expired_leases',(select count(*) from attempts where state='LOST'),
 'retries',(select count(*) from history where data->>'event'='RetryScheduled'),
 'failures',(select count(*) from runs where status in ('FAILED','TIMED_OUT','NON_DETERMINISTIC')),
 'drain_seconds',(select greatest(0,extract(epoch from now()-min(draining_at))) from worker_sessions where mode='DRAINING'),
 'cleanup_lag_seconds',(select greatest(0,extract(epoch from now()-min(closed_at+case when status in ('FAILED','TIMED_OUT') then failure else success end))) from runs cross join retention where purged_at is null and closed_at is not null),
 'log_drops',(select count(*) from log_buffers where incomplete))
$$;

-- Intervals are derived from immutable dispatch identities, never from replay output.
create or replace view execution_graph as
select s.run_id,s.step_id,coalesce(s.handler,h.data->>'kind',s.step_id) label,
 array(select prev.step_id from steps prev where prev.run_id=s.run_id and prev.position<s.position
  and prev.step_id<>'' and prev.original is null order by prev.position desc limit 1) predecessors,
 null::uuid child_run_id,
 (select coalesce(jsonb_agg(jsonb_strip_nulls(jsonb_build_object('kind',kind,'start_at',t0,'end_at',t1)||meta)
  order by t0,kind),'[]') from (
  select 'RUNNING' kind,a.began_at t0,a.ended_at t1,
   jsonb_build_object('attempt_id',a.attempt_id,'worker_session_id',a.session_id,'build_id',a.build,
     'trace_id',a.trace_id,'error_code',a.message->'outcome'->>'failure','outcome',a.state) meta
   from attempts a where a.run_id=s.run_id and a.step_id=s.step_id
  union all
  select case when q.dispatch_no>1 then 'RETRY_WAIT' else 'LIMIT' end,q.queued_at,
   case when q.due_at<=statement_timestamp() then q.due_at end,'{}'::jsonb
   from commands q where q.run_id=s.run_id and q.step_id=s.step_id
   and q.due_at>q.queued_at+interval '1 millisecond'
  union all
  select 'QUEUED',greatest(q.due_at,q.queued_at),coalesce(a.began_at,r.closed_at),'{}'::jsonb
   from commands q left join attempts a using(command_id)
   where q.run_id=s.run_id and q.step_id=s.step_id and q.due_at<=statement_timestamp()
  union all
  select case h.data->>'kind' when 'sleep' then 'TIMER' when 'wait_signal' then 'SIGNAL' else 'CHILD' end,h.at,
   coalesce((select min(at) from history e where e.run_id=s.run_id and e.seq>h.seq and e.data->>'step_id'=s.step_id and
    e.data->>'event' in ('TimerFired','SignalConsumed','SignalTimedOut','GatherCompleted','ChildStarted','ChildResult')),r.closed_at),'{}'::jsonb
   where h.data->>'kind' in ('sleep','wait_signal','wait_child','start_child','gather')
  union all
  select 'REVIEW',e.at,(select min(at) from history f where f.run_id=e.run_id and f.seq>e.seq
    and f.data->>'event'='Resolved' and f.data->>'step_id'=s.step_id),'{}'::jsonb
   from history e where e.run_id=s.run_id and e.data->>'step_id'=s.step_id and e.data->>'event'='NeedsReview'
 ) v where t0 is not null) intervals
from steps s join runs r using(run_id)
left join history h on h.run_id=s.run_id and h.seq=s.position
where s.step_id<>'' and r.purged_at is null and not exists(select from graph_nodes n where n.run_id=s.run_id and n.step_id=s.step_id)
union all
select c.parent,c.path,y.workflow,'{}'::text[],c.child,
 jsonb_build_array(jsonb_strip_nulls(jsonb_build_object('kind','CHILD','start_at',y.eligible_at,'end_at',y.closed_at,'outcome',y.status)))
 from children c join runs y on y.run_id=c.child join runs p on p.run_id=c.parent
 where p.purged_at is null and not exists(select from steps where run_id=c.parent and step_id=c.path)
union all
select run_id,step_id,label,predecessors,child_run_id,intervals from graph_nodes;
