create or replace function deliver(r uuid) returns void language plpgsql as $$
declare x runs; link children; k text; v jsonb; cmd jsonb;
begin
 select * into strict x from runs where run_id=r for update;
 if x.closed_at is not null then return; end if;
 for link in update children c set outcome=jsonb_build_object('run_id',z.run_id,'status',z.status,'value',z.result)
 from runs z where c.parent=r and c.child=z.run_id and c.outcome is null and z.closed_at is not null returning c.* loop
  perform emit(r,jsonb_build_object('event',case when link.outcome->>'status'='SUCCEEDED' then 'ChildSucceeded' else 'ChildFailed' end,'step_id',link.path,'child',link.child,'value',link.outcome->'value','status',link.outcome->'status'));
  if x.intent is null and link.in_window then
   with released as (update commands set due_at=clock_timestamp() where command_id=(
    select q.command_id from children c join commands q on q.run_id=c.child
    where c.parent=r and c.group_step=link.group_step and q.due_at='infinity' and q.state='READY'
    order by c.ordinal limit 1) returning run_id)
   update children set in_window=true where child in (select run_id from released);
  end if;
 end loop;
 if x.closing is not null then
  -- Only failure needs to unwind pending compensations. close_run dismisses
  -- unused ones on success, cancellation or timeout.
  if not x.stopped and not exists(select from children where parent=r and outcome is null)
   and not exists(select from compensations where run_id=r
    and (state='ACTIVE' or (state='PENDING' and x.closing?'failure'))) then
   perform close_run(r,x.closing);
  end if;
  return;
 end if;
 select s.step_id,h.data into k,cmd from steps s join history h on h.run_id=s.run_id and h.seq=s.position
 where s.run_id=r and s.state='WAITING' and h.data->>'kind' in ('gather','wait_child');
 if not found then return; end if;
 if cmd->>'kind'='gather' then
  select jsonb_agg(outcome order by ordinal) into v from children where parent=r and group_step=k having bool_and(outcome is not null);
 else
  select outcome into v from children where parent=r and path=cmd->>'start';
 end if;
 if v is not null then perform answer(r,k,v); end if;
end$$;

-- A parent stranded by V1 has no more child outcomes for workflow_tick to deliver.
do $$
begin
 perform deliver(x.run_id) from runs x
 where x.closed_at is null and x.status in ('WAITING','CANCELLING')
  and x.closing ?| array['success','cancel','timeout']
  and exists(select from compensations where run_id=x.run_id and state='PENDING')
  and not exists(select from children where parent=x.run_id and outcome is null)
 order by x.run_id for update;
end$$;
