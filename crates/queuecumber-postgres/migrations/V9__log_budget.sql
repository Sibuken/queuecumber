-- The budget covers the JSON text shown in the panel. Keep a small marker
-- until normal TTL cleanup so a delayed snapshot cannot recreate its payload.
alter table retention
 add column log_max_bytes bigint not null default 1073741824 check (log_max_bytes>=0),
 add column log_high int not null default 90,
 add column log_low int not null default 75,
 add constraint log_watermarks check (log_low>=0 and log_low<log_high and log_high<=100);

alter table log_buffers
 add column evicted boolean not null default false,
 add column entry_bytes int generated always as (coalesce(octet_length(entries::text),0)) stored,
 drop constraint log_buffers_entries_check,
 add constraint log_buffers_entries_check check (jsonb_array_length(entries)<=500 and entry_bytes<=262144),
 add constraint evicted_payload check (not evicted or entries is null);
create index log_age on log_buffers (coalesce(last_batch_at,'-infinity'),attempt_id)
 where entry_bytes>0;

-- Each transaction updates only its backend's stripe, even for mixed upserts.
-- Stripes contain signed deltas, and only the sum represents current usage.
create table log_usage (stripe int primary key, bytes bigint not null) with (fillfactor=50);
insert into log_usage select i,0 from generate_series(0,63) i;
update log_usage set bytes=(select coalesce(sum(entry_bytes),0) from log_buffers) where stripe=0;

create function account_log_bytes() returns trigger language plpgsql
set search_path=queuecumber,pg_catalog as $$
declare delta bigint:=0;
begin
 if tg_op='TRUNCATE' then update log_usage set bytes=0; return null; end if;
 if tg_op<>'DELETE' then select coalesce(sum(entry_bytes),0) into delta from incoming; end if;
 if tg_op<>'INSERT' then select delta-coalesce(sum(entry_bytes),0) into delta from previous; end if;
 if delta<>0 then update log_usage set bytes=bytes+delta where stripe=pg_backend_pid()%64; end if;
 return null;
end$$;
create trigger log_inserts after insert on log_buffers referencing new table as incoming
 for each statement execute function account_log_bytes();
create trigger log_updates after update on log_buffers referencing new table as incoming old table as previous
 for each statement execute function account_log_bytes();
create trigger log_deletes after delete on log_buffers referencing old table as previous
 for each statement execute function account_log_bytes();
create trigger log_truncate after truncate on log_buffers for each statement execute function account_log_bytes();

-- Only the elected coordinator advances the sweep. Persist its cursor so
-- leadership changes do not lose hysteresis or restart a large scan.
create table log_pressure (
 singleton boolean primary key default true check(singleton),
 phase int not null default 0,
 after_time timestamptz not null default '-infinity',
 after_id uuid not null default '00000000-0000-0000-0000-000000000000',
 cutoff timestamptz,
 evicted bigint not null default 0
);
insert into log_pressure default values;

create view log_storage as
 select (select sum(bytes)::bigint from log_usage) bytes,
 log_max_bytes max_bytes,log_high high,log_low low,evicted,phase<>0 active
 from retention cross join log_pressure;

create function evict_logs(t timestamptz, batch int) returns boolean language plpgsql
set search_path=queuecumber,pg_catalog as $$
declare
 p log_pressure; policy retention; used bigint; target bigint; removed int;
 consumed bigint; last_time timestamptz; last_id uuid; more boolean;
begin
 if batch is null or batch not between 1 and 500 then raise exception 'invalid eviction batch'; end if;
 select * into strict policy from retention;
 select * into strict p from log_pressure;
 select sum(bytes) into used from log_usage;
 target:=floor(policy.log_max_bytes::numeric*policy.log_low/100);
 if p.phase=0 and (policy.log_max_bytes=0 or used<ceil(policy.log_max_bytes::numeric*policy.log_high/100)) then
  return false;
 end if;
 select * into p from log_pressure for update skip locked;
 if not found then return false; end if;
 if policy.log_max_bytes=0 or used<=target then
  update log_pressure set phase=0,cutoff=null where singleton;
  return false;
 end if;
 if p.cutoff is null then
  p.phase:=1; p.cutoff:=t; p.after_time:='-infinity'; p.after_id:='00000000-0000-0000-0000-000000000000';
 end if;

 -- Seek a bounded page in age order. Do not sort the whole journal when
 -- there are few eligible rows. A locked row is retried in the next sweep.
 with page as materialized (
  select attempt_id,coalesce(last_batch_at,'-infinity') stamp
  from log_buffers where entry_bytes>0
   and (coalesce(last_batch_at,'-infinity'),attempt_id)>(p.after_time,p.after_id)
   and coalesce(last_batch_at,'-infinity')<=p.cutoff
  order by coalesce(last_batch_at,'-infinity'),attempt_id limit 1024
 ), eligible as materialized (
  select l.attempt_id,w.stamp,l.entry_bytes
  from page w join log_buffers l using(attempt_id) join attempts a using(attempt_id)
  join runs r using(run_id)
  where l.entry_bytes>0 and coalesce(l.last_batch_at,'-infinity')=w.stamp
   and a.ended_at is not null and a.state<>'RUNNING'
   and (a.ended_at<=t-policy.logs or l.expires_at<=t or
    p.phase=case r.status when 'SUCCEEDED' then 1 when 'CANCELLED' then 2
             when 'FAILED' then 3 when 'TIMED_OUT' then 3 end)
  order by w.stamp,w.attempt_id limit batch for update of l skip locked
 ), ranked as (
  select *,sum(entry_bytes) over(order by stamp,attempt_id)-entry_bytes prior from eligible
 ), cleared as (
  update log_buffers l set entries=null,evicted=true,incomplete=false
  from ranked e where l.attempt_id=e.attempt_id and e.prior<used-target
  returning e.attempt_id,e.stamp,e.entry_bytes
 ), cursor_row as (
  (select stamp,attempt_id from cleared order by stamp desc,attempt_id desc limit 1)
  union all
  (select stamp,attempt_id from page where not exists(select from cleared)
   order by stamp desc,attempt_id desc limit 1)
 )
 select (select count(*) from cleared),(select coalesce(sum(entry_bytes),0) from cleared),
 (select stamp from cursor_row),(select attempt_id from cursor_row)
 into removed,consumed,last_time,last_id;

 more:=true;
 if used-consumed<=target then
  p.phase:=0; p.cutoff:=null; more:=false;
 elsif last_id is null then
  p.after_time:='-infinity'; p.after_id:='00000000-0000-0000-0000-000000000000';
  if p.phase=3 then p.cutoff:=null; more:=false;
  else p.phase:=p.phase+1; end if;
 else
  p.after_time:=last_time; p.after_id:=last_id;
 end if;
 update log_pressure set phase=p.phase,after_time=p.after_time,after_id=p.after_id,
  cutoff=p.cutoff,evicted=evicted+removed where singleton;
 return more;
end$$;
