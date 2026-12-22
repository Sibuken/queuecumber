# Maintain the PostgreSQL journal

If disk usage grows while the queue is empty, check three things separately. How much history is still retained? Are dead tuples accumulating? Are indexes growing faster than the table?

## Measure the largest tables

```sql
SELECT relname, pg_total_relation_size(relid) AS total_bytes,
       pg_indexes_size(relid) AS index_bytes,
       n_live_tup, n_dead_tup, last_autovacuum, last_autoanalyze
FROM pg_stat_user_tables
WHERE schemaname = 'queuecumber'
ORDER BY total_bytes DESC;

SELECT relname, indexrelname, idx_scan,
       pg_relation_size(indexrelid) AS bytes
FROM pg_stat_user_indexes
WHERE schemaname = 'queuecumber'
ORDER BY bytes DESC;
```

Compare samples over a representative workload, including recovery and scheduled jobs. Row counts are estimates. Check when [PostgreSQL statistics](https://www.postgresql.org/docs/15/monitoring-stats.html) were reset. A low scan count alone cannot identify a redundant index. Inspect constraints and query plans before changing indexes managed by migrations.

## Check the retention policy

```sql
SELECT success, failure, logs, receipt_ttl, audit_ttl
FROM queuecumber.retention;

SELECT status, count(*) AS past_window, min(closed_at) AS oldest
FROM queuecumber.runs CROSS JOIN queuecumber.retention
WHERE purged_at IS NULL
  AND closed_at <= now() - CASE WHEN status IN ('FAILED','TIMED_OUT')
                                THEN failure ELSE success END
GROUP BY status;
```

The default history window is 30 days for `FAILED` and `TIMED_OUT`, seven days for other closed runs. Log buffers have a three-day policy and can expire earlier. Management receipts have 90 days and audit records 365 days. [Request keys](../guides/keys.md) expire according to their own TTL. Keys without a TTL persist.

The elected coordinator processes up to 200 items per category about once a minute. Each category runs in a separate transaction with a 1.5-second statement timeout. Every two seconds the coordinator retries categories that filled their batch or failed. A timeout on audit cleanup leaves completed key deletions intact. A manual call to `queuecumber.cleanup(now(),32)` limits each category to 32 items and returns only the number of run histories purged.

`queuecumber_cleanup_batch_full` is 1 if any category reached its limit in the last pass. The gauges `queuecumber_cleanup_keys_lag_seconds`, `queuecumber_cleanup_logs_lag_seconds`, `queuecumber_cleanup_receipts_lag_seconds` and `queuecumber_cleanup_audit_lag_seconds` show the longest delay past expiry among items processed in the most recent batch for each category. They are zero for an empty batch. Locked items may still be waiting.

If a category fails, the coordinator sets `queuecumber_cleanup_failed` to 1 and omits the batch gauges until the retry succeeds. The coordinator keeps this flag available at `/metrics` even if the global metrics query times out.

Run `queuecumber db migrate` before starting the updated workers. Migration V7 builds two partial indexes on `audit(at)`. On a large journal, schedule the migration when writes to `audit` can wait for index creation.

Cleanup removes history and graph nodes, then marks the run with `purged_at`. The run row remains. A child may still be needed by its parent. Running attempts, outstanding compensations and steps under review can also block cleanup. Inspect these before changing retention. Never delete related rows by hand to clear a backlog.

## If the table stays large

Ordinary [vacuuming](https://www.postgresql.org/docs/15/routine-vacuuming.html) makes space reusable inside a table. Check long transactions, autovacuum activity and write rate if dead tuples keep accumulating. Rehearse per-table autovacuum tuning on a copy. Measure queue latency and WAL growth under the same load. Allow backup space and test [restore](../guides/restore.md) before shortening retention.
