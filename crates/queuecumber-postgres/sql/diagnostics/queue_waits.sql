-- Queuecumber admission waits, across all tenants. Use only as operator.
-- The blocked() function uses the application's search path.
BEGIN READ ONLY;
SET LOCAL search_path = pg_catalog, queuecumber;
SET LOCAL statement_timeout = '5s';

SELECT w.queue, w.pool, w.reason, r.run_id AS waiting_run,
       h.run_id AS holding_run, h.status AS holding_status
FROM waiting_commands AS w
JOIN runs AS r USING (run_id)
JOIN LATERAL (
    SELECT prior.run_id, prior.status
    FROM runs AS prior
    WHERE w.reason = 'LOCK' AND prior.namespace = r.namespace
      AND prior.resource_key = r.resource_key AND prior.lock_ticket < r.lock_ticket
      AND prior.closed_at IS NULL
    UNION ALL
    SELECT owner.run_id, owner.status
    FROM reservations AS slot
    JOIN runs AS owner ON owner.run_id = slot.run_id
    WHERE w.reason = 'QUOTA' AND slot.namespace = r.namespace
      AND slot.name = r.quota_name AND slot.key = r.quota_key
) AS h ON TRUE
WHERE w.reason IN ('LOCK', 'QUOTA')
ORDER BY w.queue, w.pool, waiting_run, holding_run;

COMMIT;
