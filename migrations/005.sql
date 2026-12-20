set local search_path=queuecumber,public;
-- Only the configured identity database supplies credentials and grants.
create table if not exists login_codes(digest bytea primary key,subject text not null,
 expires_at timestamptz not null default now()+interval '60 seconds');
create table if not exists grants(subject text,cluster text,namespace text,tenant text,
 permissions text[] not null,workflows text[] not null,primary key(subject,cluster,namespace,tenant));
create table if not exists sessions(digest bytea primary key,subject text not null,csrf text not null,
 expires_at timestamptz not null default now()+interval '30 minutes');
create table if not exists cluster_sync(cluster text primary key, last_sync timestamptz not null);
create table if not exists manual_operations(run_id uuid primary key references runs,volume_id text not null,actor text not null);
create table if not exists management_audit(
 command_id uuid primary key,cluster text,namespace text,tenant text,target text,action text,
 subject text,reason text,at timestamptz default clock_timestamp(),outcome text);
create table if not exists receipts(scope jsonb,key text,fingerprint bytea,command_id uuid references management_audit,
 status int,response jsonb,primary key(scope,key));
create table if not exists page_tokens(token uuid primary key default gen_random_uuid(),scope jsonb,position jsonb,
 expires_at timestamptz default now()+interval '10 minutes');
create index if not exists token_expiry on page_tokens(expires_at);
alter table schedules add column if not exists version bigint not null default 1;
create or replace function bump_schedule() returns trigger language plpgsql as $$
begin
 if (old.definition,old.paused) is distinct from (new.definition,new.paused) then new.version:=old.version+1; end if;
 return new;
end$$;
create or replace trigger schedule_version before update on schedules for each row execute function bump_schedule();

create table if not exists graph_nodes(run_id uuid references runs,step_id text,label text,predecessors text[],
 intervals jsonb,child_run_id uuid,primary key(run_id,step_id));
create table if not exists log_buffers(attempt_id uuid primary key references attempts,last_batch_at timestamptz,
 incomplete boolean,entries jsonb check(jsonb_array_length(entries)<=500 and octet_length(entries::text)<=262144),
 expires_at timestamptz);
create or replace view open_reviews as
 select r.namespace,r.tenant,r.run_id,r.revision,s.step_id,s.handler,s.effect_id,h.attempt_id
 from runs r join steps s using(run_id)
 join lateral (select attempt_id from history where run_id=r.run_id and data->>'event'='NeedsReview'
 and data->>'step_id'=s.step_id order by seq desc limit 1) h on true
 join attempts a on a.run_id=r.run_id and a.attempt_id=h.attempt_id
 join steps src on src.run_id=r.run_id and src.step_id=a.step_id and coalesce(src.original,src.step_id)=s.step_id
 and src.effect_id=s.effect_id
 where r.status='NEEDS_REVIEW' and s.state='NEEDS_REVIEW';
create or replace view run_cards as
 select r.namespace,r.tenant tenant_id,r.workflow,r.version,r.run_id,r.status state,r.revision,
 r.eligible_at created_at,r.eligible_at,r.started_at,r.closed_at,p.parent parent_run_id,r.source_run,
 coalesce((select queue from commands where run_id=r.run_id order by dispatch_no limit 1),'default') queue,
 (select min(due_at) from timers where run_id=r.run_id and state='ARMED') next_wake_at,
 coalesce((select reason from waiting_commands where run_id=r.run_id order by command_id limit 1),
 case when r.status in ('WAITING','NEEDS_REVIEW','NON_DETERMINISTIC') then r.status end) wait_reason,
 coalesce(g.summary,'{}'::jsonb) summary,
 r.status in ('FAILED','TIMED_OUT','NON_DETERMINISTIC') or coalesce(g.summary ?| array['failed','timed_out'],false) has_errors,r.stopped
 from runs r left join children p on p.child=r.run_id
 left join lateral (select jsonb_object_agg(category,n) summary from (
 select case when not c.in_window and y.status='CANCELLED' and y.started_at is null then 'skipped'
 when y.status='QUEUED' then 'pending' when y.status in ('WAITING','RUNNING','CANCELLING') then 'running'
 when y.status in ('NEEDS_REVIEW','NON_DETERMINISTIC') then 'review' else lower(y.status) end category,count(*) n
 from children c join runs y on y.run_id=c.child where c.parent=r.run_id group by 1) counts) g on true;

create table if not exists destinations(namespace text,tenant text,name text,primary key(namespace,tenant,name));
create table if not exists outbox(event_id uuid primary key default gen_random_uuid(),
 namespace text,tenant text,destination text,kind text,total int not null default 1,
 created_at timestamptz default clock_timestamp(),due timestamptz default clock_timestamp()+interval '250 milliseconds',
 state text default 'pending',attempts int default 0);
create unique index if not exists grouping on outbox(namespace,tenant,destination,kind) where state='pending' and attempts=0;
create or replace function management_event() returns trigger language plpgsql as $$
declare kind_name text:=new.data->>'event';
begin
 perform pg_notify('qc_changes','');
 if kind_name in ('WorkflowFailed','TimedOut','Divergence','NeedsReview','CompensationStopped') then
 insert into outbox(namespace,tenant,destination,kind)
 select r.namespace,r.tenant,d.name,kind_name from runs r join destinations d using(namespace,tenant)
 where r.run_id=new.run_id
 on conflict(namespace,tenant,destination,kind) where state='pending' and attempts=0
 do update set total=outbox.total+1;
 end if;
 return new;
end$$;
create or replace trigger management_event after insert on history for each row execute function management_event();

-- Only the safe first page. Authorization is checked before every cache read.
create table if not exists cluster_pages(subject text,cluster text,namespace text,tenant text,
 last_sync timestamptz not null,items jsonb not null,primary key(subject,cluster,namespace,tenant));
