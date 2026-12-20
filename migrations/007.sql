set local search_path=queuecumber,public;
-- Read-only demand. Only the elected worker transaction can issue commands.
create or replace function wake_demand(q text,p text default null)
returns bigint language sql stable set search_path=queuecumber,pg_catalog as $$
 select count(*) from (
 select c.command_id from commands c join runs r using(run_id)
 join steps s using(run_id,step_id)
 join routes rt on rt.name=s.handler and rt.registration_id=c.registration
 where c.state='READY' and c.queue=q and (p is null or c.pool=p)
 and c.due_at<=now() and coalesce(c.retry_at,'-infinity')<=now()
 and r.status in ('QUEUED','RUNNING','WAITING') and blocked(r) is null
 union all select null from timers t join runs r using(run_id) join routes rt on rt.name=r.workflow
 where t.state='ARMED' and t.due_at<=now() and rt.queue=q and (p is null or p='workflow')
 union all select null from schedules s join routes rt on rt.name=s.definition->>'workflow'
 where not s.paused and s.next_at<=now() and rt.queue=q and (p is null or p='workflow')
 union all select null from attempts a join commands c using(command_id)
 where a.state='RUNNING' and least(a.lease_until,a.attempt_deadline)<=now()
 and c.queue=q and (p is null or p=c.pool)
 union all select null from runs r join routes rt on rt.name=r.workflow
 where r.closed_at is null and (r.deadline_at<=now() or (r.started_at is null and r.queue_deadline<=now()))
 and rt.queue=q and (p is null or p='workflow')
 ) work
$$;

create table if not exists watchers(
 project text not null, build text not null, expires_at timestamptz not null,
 primary key(project,build));
