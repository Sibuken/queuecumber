-- The command releases its slot before finish() dispatches follow-up work.
-- The attempt remains locked until its final status and reply are written.
create or replace function wake_worker_for(cmd commands) returns void language plpgsql as $$
declare target uuid; current_build text;
begin
 select build into current_build from deployments where namespace='cloud' and worker_group='cloud';
 with candidates as (
   (select id,slots from worker_sessions where queue=cmd.queue and build=current_build
     and active and ready and mode='SERVING' and expires_at>statement_timestamp()
     and slots ? cmd.pool and id>=cmd.command_id order by id limit 8)
   union all
   (select id,slots from worker_sessions where queue=cmd.queue and build=current_build
     and active and ready and mode='SERVING' and expires_at>statement_timestamp()
     and slots ? cmd.pool and id<cmd.command_id order by id limit 8)
   limit 8
 )
 select w.id into target from (select * from candidates order by random() limit 8) w
 where (w.slots->>cmd.pool)::int > (
   select count(*) from attempts a join commands c using(command_id)
   where a.session_id=w.id and a.state='RUNNING' and c.pool=cmd.pool and c.state='CLAIMED')
 limit 1;
 if found and pg_try_advisory_xact_lock(17439004, hashtext(target::text)) then
  perform pg_notify('qc_'||replace(target::text,'-',''),'');
 end if;
end$$;

create or replace function finish(j jsonb,lost boolean default false) returns jsonb language plpgsql as $$
declare tok jsonb:=j->'token'; r uuid:=(tok->>'run_id')::uuid; k text:=tok->>'step_id';
 x runs; s steps; c commands; a attempts; o jsonb:=j->'out'; reply jsonb;
 stale jsonb:='{"status":"STALE"}'; answer text:='COMMITTED'; expired boolean; finished timestamptz;
begin
 select * into x from runs where run_id=r for update;
 select * into s from steps where run_id=r and step_id=k for update;
 select * into c from commands where command_id=(tok->>'command_id')::uuid and run_id=r and step_id=k for update;
 select * into a from attempts where attempt_id=(tok->>'attempt_id')::uuid and token=tok and session_id=(j->>'session')::uuid for update;
 if not found then return stale; end if;
 if a.ack is not null then
  -- The locked attempt already matched the full token and worker session.
  -- Older messages also contain the token. Leave them in place on upgrade.
  if a.message=(case when a.message?'token' then j else j-'token' end) then
   return a.ack||'{"status":"DUPLICATE"}'::jsonb;
  end if;
  insert into conflicts(attempt_id) values(a.attempt_id);
  return '{"status":"CONFLICT"}';
 end if;
 expired:=clock_timestamp()>=least(a.lease_until,a.attempt_deadline);
 if a.state<>'RUNNING' or s.epoch<>a.epoch or c.state<>'CLAIMED' or expired<>lost or x.closed_at is not null then return stale; end if;
 if lost then
  update attempts set state='LOST' where attempt_id=a.attempt_id;
 else
  finished:=clock_timestamp();
 end if;
 update commands set state=case when lost then 'LOST' else 'DONE' end where command_id=c.command_id;
 -- activity_result writes DONE with the result for ordinary successes.
 -- Reconciliation can finish a different step, so close its own step here.
 if k='' or s.original is not null or not (o?'success') or o?'unknown' or o?'retryable' then
  update steps set state='DONE' where run_id=r and step_id=k;
 end if;
 if o='{"not_sent":true}'::jsonb and not lost and k<>'' and x.intent is null then
  -- Only the local supervisor can prove that no IPC write was attempted.
  update steps set calls=calls-1 where run_id=r and step_id=k;
  perform enqueue(r,k);
 elsif k<>'' then
  perform activity_result(r,k,o,a.attempt_id);
 elsif lost or x.revision<>a.base_revision or (j->>'base')::bigint is distinct from a.base_revision then
  answer:='REVISION_CONFLICT';
  perform enqueue(r,'');
 else perform activate(r,o,a.attempt_id); end if;
 select jsonb_build_object('status',answer,'revision',revision) into reply from runs where run_id=r;
 if not lost then
  update attempts set state='DONE',ended_at=finished,message=j-'token',ack=reply
   where attempt_id=a.attempt_id;
 end if;
 return reply;
end$$;

-- Advance the revision with the status change. Use the returned revision
-- for the matching history event in both close_run and activate.
create or replace function close_run(r uuid,o jsonb) returns void language plpgsql as $$
declare n bigint; st text:=case when o?'success' then 'SUCCEEDED' when o?'cancel' then 'CANCELLED'
 when o?'timeout' then 'TIMED_OUT' else 'FAILED' end;
begin
 if exists(select from children where parent=r and outcome is null) then
  update runs set closing=o,status=case when intent is null then 'WAITING' else 'CANCELLING' end where run_id=r;
  return;
 end if;
 update runs set revision=revision+1,status=st,result=coalesce(o->'success',o->'failure'),closing=null,closed_at=clock_timestamp()
 where run_id=r and closed_at is null returning revision into n;
 if not found then return; end if;
 update compensations set state='DISMISSED' where run_id=r and state='PENDING';
 insert into history(run_id,seq,data) values(r,n,jsonb_build_object('event',case st when 'SUCCEEDED' then 'WorkflowSucceeded'
 when 'FAILED' then 'WorkflowFailed' when 'CANCELLED' then 'Cancelled' else 'TimedOut' end,
 'value',coalesce(o->'success',o->'failure')));
end$$;

create or replace function activate(r uuid,o jsonb,a uuid) returns void language plpgsql as $$
declare cmd jsonb:=o->'command'; k text:=cmd->>'step_id'; d jsonb; n bigint;
begin
 if compose(r,o,a) then return; end if;
 if o?'command' then
  if k is distinct from ('s'||(select count(*)+1 from steps where run_id=r and step_id<>'' and original is null)) then raise exception 'invalid path'; end if;
  update runs set revision=revision+1,status='WAITING' where run_id=r returning revision into strict n;
  insert into history(run_id,seq,data,attempt_id) values(r,n,cmd||jsonb_build_object('event','CommandRecorded'),a);
  if cmd->>'kind'='sleep' then
   if (cmd->>'duration_ms')::bigint<0 then raise exception 'invalid timer'; end if;
   insert into steps(run_id,step_id,position,state) values(r,k,n,'WAITING');
   insert into timers(run_id,step_id,due_at) values(r,k,clock_timestamp()+(cmd->>'duration_ms')::bigint*interval '1 millisecond');
   perform pg_notify('qc_maintenance','timer');
  else
   select definition into strict d from catalog where name=cmd->>'handler' and definition->>'kind'='activity';
   insert into steps(run_id,step_id,handler,input,position,effect_id,policy)
    values(r,k,cmd->>'handler',cmd->'input',n,r::text||'/'||k,d);
   perform enqueue(r,k);
  end if;
 elsif o?'divergence' then
  perform emit(r,jsonb_build_object('event','Divergence','details',o->'divergence'),a);
  update runs set status='NON_DETERMINISTIC' where run_id=r;
 else raise exception 'invalid activation'; end if;
end$$;

create or replace function claim(j jsonb, max_claims int) returns setof jsonb language plpgsql as $$
declare
 candidates refcursor;
 u worker_sessions; g deployments; c commands; s steps; x runs; t timestamptz;
 cursor_row turns; weighted boolean; granted int:=0; class record; ms bigint; max_active int;
 parent_id uuid; a uuid; tok jsonb; h jsonb; lim timestamptz;
begin
 if max_claims is null or max_claims not between 1 and 4 then raise exception 'invalid claim capacity'; end if;
 select * into strict g from deployments where namespace='cloud' and worker_group='cloud' for share;
 select * into u from worker_sessions where id=(j->>'session')::uuid and active and build=g.build for share;
 if not found then return; end if;
 if u.expires_at<=clock_timestamp() or u.mode<>'SERVING' then return; end if;
 -- Use the whole registered route, including idle handlers. Never bypass
 -- the shared cursor simply because one priority or key is ready right now.
 select exists(select from catalog where definition->>'pool'=j->>'pool'
    and coalesce(definition->>'queue','default')=u.queue
    and (definition ? 'priority' or definition ? 'fairness_key')) into weighted;
 if weighted then
  select * into cursor_row from turns where namespace=g.namespace and queue=u.queue and pool=j->>'pool' for update skip locked;
  if not found then return; end if;
 else
  cursor_row.slot:=8; -- first normal position
 end if;
 <<positions>>
 loop
  -- Each successful admission advances past empty classes, never accumulating debt.
  for class in select weight,min(offset_no) distance from generate_series(0,case when weighted then 11 else 0 end) offset_no
   cross join lateral (select (array[2,2,2,2,2,2,2,2,1,1,1,0])[1+((cursor_row.slot+offset_no)%12)] weight) w
   group by weight order by distance loop
   -- Keep FIFO on the due_commands index. A computed wrap flag forces
   -- even an unweighted route to sort the whole backlog before LIMIT.
   if not weighted then
    open candidates for
    select q.* from commands q
    cross join lateral (
      select 1 from runs y join steps st on st.run_id=y.run_id and st.step_id=q.step_id
      join routes rt on rt.name=st.handler and rt.registration_id=q.registration and rt.queue=q.queue and rt.pool=q.pool
      where y.run_id=q.run_id and u.handlers ? st.handler and (u.manifest is null or u.manifest->>st.handler=q.registration)
      and y.closed_at is null and y.deadline_at>statement_timestamp() and (y.started_at is not null or y.queue_deadline>statement_timestamp())
      and eligible(y) limit 1
    ) eligible_run
    where q.namespace=g.namespace and q.pool=j->>'pool' and q.queue=u.queue
      and q.priority=1 and q.fair='' and q.state='READY'
      and q.due_at<=statement_timestamp() and coalesce(q.retry_at,'-infinity')<=statement_timestamp()
    order by q.due_at,q.command_id limit 32;
   else
    open candidates for
    select (q.cmd).* from (
      select q as cmd,q.*, (q.fair<=coalesce(cursor_row.last_keys->>class.weight::text,'')) as wrapped from commands q
      where q.namespace=g.namespace and q.pool=j->>'pool' and q.queue=u.queue and q.priority=class.weight
      and q.state='READY' and q.due_at<=statement_timestamp() and coalesce(q.retry_at,'-infinity')<=statement_timestamp()
      order by wrapped,q.fair,q.due_at,q.command_id offset 0
    ) q cross join lateral (
      select 1 from runs y join steps st on st.run_id=y.run_id and st.step_id=q.step_id
      join routes rt on rt.name=st.handler and rt.registration_id=q.registration and rt.queue=q.queue and rt.pool=q.pool
      where y.run_id=q.run_id and u.handlers ? st.handler and (u.manifest is null or u.manifest->>st.handler=q.registration)
      and y.closed_at is null and y.deadline_at>statement_timestamp() and (y.started_at is not null or y.queue_deadline>statement_timestamp())
      and eligible(y) limit 1
    ) eligible_run
    order by q.wrapped,q.fair,q.due_at,q.command_id limit 32;
   end if;
   loop
    fetch candidates into c;
    exit when not found;
    select capacity into max_active from quotas l join runs y on y.namespace=l.namespace and y.quota_name=l.name and y.quota_key=l.key
     where y.run_id=c.run_id and y.started_at is null for update of l skip locked;
    select parent into parent_id from children where child=c.run_id;
    if found and exists(select from runs where run_id=c.run_id and started_at is null) then
     perform from runs where run_id=parent_id and intent is null and closed_at is null for update skip locked;
     if not found then continue; end if;
    end if;
    select * into x from runs where run_id=c.run_id and status in ('QUEUED','RUNNING','WAITING') for update skip locked;
    if not found then continue; end if;
    select * into s from steps where run_id=x.run_id and step_id=c.step_id and state in ('READY','RETRY_WAIT') for update skip locked;
    if not found or not (u.handlers ? s.handler) then continue; end if;
    perform from commands where command_id=c.command_id and state='READY'
     and coalesce(retry_at,'-infinity')<=statement_timestamp() for update skip locked;
    if not found then continue; end if;
    t:=clock_timestamp();
    if u.expires_at<=t or c.due_at>t or x.deadline_at<=t or (x.started_at is null and x.queue_deadline<=t) then continue; end if;
    if blocked(x) is not null then continue; end if;
    -- Different batches can visit rate keys in opposite order. The bucket
    -- may not exist yet, so a row lock alone cannot skip a concurrent insert.
    -- A hash collision only defers admission. spend still checks the exact key.
    if c.rate_policy is not null and not pg_try_advisory_xact_lock(
        hashtext(c.namespace||'/'||c.rate_policy),hashtext(c.rate_key)) then continue; end if;
    if x.started_at is null and x.quota_name is not null then
     if max_active is null then continue; end if;
     insert into reservations values(x.namespace,x.quota_name,x.quota_key,x.run_id);
    end if;
    if c.rate_policy is not null then
     ms:=spend(x.namespace,c.rate_policy,c.rate_key);
     if ms>0 then
      update commands set retry_at=clock_timestamp()+ms*interval '1 ms' where command_id=c.command_id;
      continue;
     end if;
    end if;
    if weighted then
     update turns set slot=(cursor_row.slot+class.distance+1)%12,
       last_keys=last_keys||jsonb_build_object(class.weight::text,c.fair)
      where namespace=g.namespace and queue=u.queue and pool=c.pool returning * into cursor_row;
    end if;
    a:=gen_random_uuid();
    if x.started_at is null and x.workflow_ms is not null then x.deadline_at:=t+x.workflow_ms*interval '1 ms'; end if;
    lim:=least(x.deadline_at,t+coalesce((s.policy->>'attempt_ms')::bigint,120000)*interval '1 ms');
    -- A resumed workflow can already be RUNNING after activity_result.
    if x.started_at is null or x.status<>'RUNNING' then
     update runs set deadline_at=x.deadline_at,started_at=coalesce(started_at,t),status='RUNNING'
      where run_id=x.run_id;
    end if;
    update steps set epoch=epoch+1,calls=calls+1,state='RUNNING' where run_id=x.run_id and step_id=c.step_id returning * into s;
    update commands set state='CLAIMED' where command_id=c.command_id;
    tok:=jsonb_build_object('run_id',x.run_id,'namespace',x.namespace,'tenant_id',x.tenant,'command_id',c.command_id,
      'attempt_id',a,'epoch',s.epoch,'step_id',s.step_id);
    insert into attempts(attempt_id,run_id,step_id,command_id,session_id,build,generation,base_revision,epoch,lease_until,attempt_deadline,token,state)
    values(a,x.run_id,s.step_id,c.command_id,u.id,u.build,g.generation,x.revision,s.epoch,least(t+interval '30 seconds',lim),lim,tok,'RUNNING');
    if c.rate_policy is not null then
     insert into permits(attempt_id,correlation,policy,key,charged) values(a,'start',c.rate_policy,c.rate_key,true);
    end if;
    if s.step_id='' then
     select jsonb_agg(data||case when registration is null then '{}'::jsonb else jsonb_build_object('registration',registration) end||jsonb_build_object('seq',seq,'at',floor(extract(epoch from at)*1000),'attempt',attempt_id) order by seq) into h from history where run_id=x.run_id;
    end if;
    return next jsonb_build_object('token',tok,'session',u.id,'base',x.revision,'history',h,'handler',s.handler,'input',s.input,
      'previous',(select replace(attempt_id::text,'-','') from attempts where run_id=x.run_id and attempt_id<>a
        order by base_revision desc,epoch desc limit 1),
      'budget_ms',floor(extract(epoch from lim-t)*1000),'effect',s.effect_id,'number',s.calls,'deadline',floor(extract(epoch from lim)*1000),'reconcile',s.original is not null);
    granted:=granted+1;
    if granted=max_claims then close candidates; return; end if;
    -- Reselect after each weighted start. Plain FIFO can keep walking the
    -- same candidates, rechecking locks and limits for every position.
    if weighted then close candidates; continue positions; end if;
   end loop;
   close candidates;
  end loop;
  exit;
 end loop positions;
end$$;
