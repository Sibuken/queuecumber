-- PostgreSQL 15. Run as the database operator. No query text or credentials.
-- A transaction can touch more than one schema. These are candidate sessions,
-- not a claim that a particular Queuecumber row caused a transaction ID wait.
WITH related AS (
    SELECT DISTINCT l.pid
    FROM pg_catalog.pg_locks AS l
    JOIN pg_catalog.pg_class AS c ON c.oid = l.relation
    JOIN pg_catalog.pg_namespace AS n ON n.oid = c.relnamespace
    WHERE n.nspname = 'queuecumber'
      AND l.database = (SELECT oid FROM pg_catalog.pg_database WHERE datname = current_database())
), waiting AS MATERIALIZED (
    SELECT l.pid, l.locktype, l.mode, l.waitstart, pg_catalog.pg_blocking_pids(l.pid) AS blockers
    FROM pg_catalog.pg_locks AS l
    JOIN related USING (pid)
    WHERE NOT l.granted AND l.pid <> pg_backend_pid()
)
SELECT DISTINCT w.pid AS waiting_pid, b.pid AS blocking_pid,
       w.locktype, w.mode AS requested_mode,
       floor(extract(epoch FROM statement_timestamp() - w.waitstart) * 1000)::bigint AS wait_ms
FROM waiting AS w
CROSS JOIN LATERAL unnest(w.blockers) AS b(pid)
ORDER BY wait_ms DESC NULLS LAST, waiting_pid, blocking_pid;
