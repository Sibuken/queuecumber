-- workflow_id was already unbounded text. Keep the index entry small even for
-- existing large addresses, and always compare the full value after probing.
create index open_workflow_address on runs
 (namespace,tenant,hashtextextended(workflow_id,0)) where closed_at is null;

-- The original signal owns the typed payload and sequence. History retention
-- cannot break replay of a receipt. A digest bounds the size of the unique key.
create table signal_receipts (
 address bytea primary key,
 run_id uuid not null,
 signal_id text not null,
 accepted_at timestamptz not null default clock_timestamp(),
 foreign key (run_id,signal_id) references signals(run_id,signal_id)
);
create index signal_receipt_expiry on signal_receipts (accepted_at);

create function signal_address(j jsonb) returns bytea language sql stable
set search_path=queuecumber,pg_catalog as $$
 select sha256(convert_to(jsonb_build_array(j->>'namespace',j->>'tenant',
                                           j->>'workflow_id',j->>'id')::text,'UTF8'))
$$;

-- An acknowledged message takes precedence even if its recipient has closed.
-- A plain handle lookup omits "id" and never reads the receipt table.
create function workflow_targets(j jsonb)
returns table(recipient uuid, handler text, acknowledged boolean)
language plpgsql stable set search_path=queuecumber,pg_catalog as $$
begin
 if j?'id' then
  return query select r.run_id,r.workflow,true
   from signal_receipts a join runs r using(run_id)
   where a.address=signal_address(j) and a.signal_id=j->>'id'
   and r.namespace=j->>'namespace' and r.tenant=j->>'tenant' and r.workflow_id=j->>'workflow_id';
  if found then return; end if;
 end if;
 return query select r.run_id,r.workflow,false from runs r
  where r.namespace=j->>'namespace' and r.tenant=j->>'tenant' and r.closed_at is null
  and hashtextextended(r.workflow_id,0)=hashtextextended(j->>'workflow_id',0)
  and r.workflow_id=j->>'workflow_id' limit 2;
end$$;

create function route_signal(j jsonb) returns jsonb language plpgsql
set search_path=queuecumber,pg_catalog as $$
declare addr bytea:=signal_address(j); targets uuid[]; prior boolean; x runs;
        old_signal signals; seq jsonb;
begin
 if coalesce(j->>'id','')='' or coalesce(j->>'workflow_id','')='' then
  raise exception 'missing signal address';
 end if;
 -- Serialize only competing deliveries of this message, including the first
 -- retry after a lost commit response. No extra locks on start or rerun.
 perform pg_advisory_xact_lock(hashtextextended(encode(addr,'hex'),13));
 select array_agg(recipient),bool_or(acknowledged) into targets,prior from workflow_targets(j);
 if targets is null then return '"missing"'; end if;
 if cardinality(targets)>1 then return '"ambiguous"'; end if;
 if targets[1]::text<>j->>'expected_run_id' or targets[1]::text<>j->>'authorized_run' then
  return '"changed"';
 end if;

 if not prior then
  select * into strict x from runs where run_id=targets[1] for update;
  if x.closed_at is not null then return '"changed"'; end if;
  -- Fresh READ COMMITTED snapshot after any lock wait. A simultaneous start
  -- committed later is ordered after this delivery. The locked run cannot close.
  if exists(select from workflow_targets(j) where recipient<>x.run_id) then
   return '"ambiguous"';
  end if;
 end if;
 select * into old_signal from signals where run_id=targets[1] and signal_id=j->>'id';
 if found then
  if old_signal.schema_id is distinct from j->>'schema' or old_signal.payload is distinct from j->'value' then
   return '"conflict"';
  end if;
  seq:=to_jsonb(old_signal.seq);
 elsif prior then
  raise exception 'missing acknowledged signal';
 else
  if x.status not in ('QUEUED','RUNNING','WAITING') or x.intent is not null
     or x.closing is not null or x.stopped then return '"unavailable"'; end if;
  seq:=receive_signal(x,j);
 end if;
 if not prior then
  insert into signal_receipts(address,run_id,signal_id) values(addr,targets[1],j->>'id');
 end if;
 return seq;
end$$;

-- Share the existing bounded maintenance budget and lag metric.
alter function cleanup_category(timestamptz,int,text) rename to cleanup_journal_category;
create function cleanup_category(t timestamptz, batch int, category text,
 out processed int, out lag_seconds double precision) language plpgsql
set search_path=queuecumber,pg_catalog as $$
declare ttl interval; removed_count int; oldest timestamptz;
begin
 select * into strict processed,lag_seconds from cleanup_journal_category(t,batch,category);
 if category<>'receipts' or processed=batch then return; end if;
 select receipt_ttl into strict ttl from retention;
 with due as (
  select a.address from signal_receipts a join runs r using(run_id)
  where a.accepted_at<=t-ttl and r.closed_at is not null
  order by a.accepted_at limit (batch-processed) for update of a skip locked
 ), removed as (
  delete from signal_receipts a using due where a.address=due.address returning a.accepted_at
 )
 select count(*),min(accepted_at) into removed_count,oldest from removed;
 processed:=processed+removed_count;
 if oldest is not null and isfinite(t) then
  lag_seconds:=greatest(lag_seconds,extract(epoch from t-(oldest+ttl)));
 end if;
end$$;
