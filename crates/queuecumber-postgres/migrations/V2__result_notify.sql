create or replace function notify_run_done() returns trigger language plpgsql as $$
begin
 if tg_op = 'INSERT'
    or old.status is distinct from new.status
    or (old.closed_at is null and new.closed_at is not null) then
  perform pg_catalog.pg_notify('qc_run_done', new.run_id::text);
 end if;
 return new;
end$$;

create or replace trigger run_done after insert or update of status, closed_at on runs for each row
 when (new.status in ('SUCCEEDED', 'FAILED', 'CANCELLED', 'TIMED_OUT', 'NON_DETERMINISTIC'))
 execute function notify_run_done();
