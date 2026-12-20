-- Install only in the business database, independently of queuecumber.outbox.
create table if not exists qc_starts (
 namespace text, tenant text, workflow text, request_key text,
 request jsonb not null, created timestamptz not null default statement_timestamp(),
 deadline timestamptz not null default statement_timestamp()+interval '24 hours',
 due timestamptz not null default statement_timestamp(),
 attempts bigint not null default 0, accepted uuid, review boolean not null default false,
 last_error text, primary key(namespace,tenant,workflow,request_key));
create index if not exists qc_starts_due on qc_starts(due) where accepted is null and not review;
