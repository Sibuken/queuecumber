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
SELECT success, failure, logs, receipt_ttl
FROM queuecumber.retention;

SELECT status, count(*) AS past_window, min(closed_at) AS oldest
FROM queuecumber.runs CROSS JOIN queuecumber.retention
WHERE purged_at IS NULL
  AND closed_at <= now() - CASE WHEN status IN ('FAILED','TIMED_OUT')
                                THEN failure ELSE success END
GROUP BY status;
```

The default history window is 30 days for `FAILED` and `TIMED_OUT`, seven days for other closed runs. Log buffers have a three-day policy and can expire earlier. Management receipts have a 90-day retention period. [Request keys](../guides/keys.md) expire according to their own TTL. Keys without a TTL persist.

The elected coordinator processes up to 200 items per category about once a minute. Each category runs in a separate transaction with a 1.5-second statement timeout. Every two seconds the coordinator retries categories that filled their batch or failed. A timeout on receipt cleanup leaves completed key deletions intact. A manual call to `queuecumber.cleanup(now(),32)` limits each category to 32 items and returns only the number of run histories purged.

`queuecumber_cleanup_batch_full` is 1 if any category reached its limit in the last pass. The gauges `queuecumber_cleanup_keys_lag_seconds`, `queuecumber_cleanup_logs_lag_seconds` and `queuecumber_cleanup_receipts_lag_seconds` show the longest delay past expiry among items processed in the most recent batch for each category. They are zero for an empty batch. Locked items may still be waiting.

If a category fails, the coordinator sets `queuecumber_cleanup_failed` to 1 and omits the batch gauges until the retry succeeds. The coordinator keeps this flag available at `/metrics` even if the global metrics query times out.

Before upgrading, export any operator audit records you need to keep. Stop old workers and gateways, run `queuecumber db migrate` and deploy matching clients and panel assets. V12 replaces `audit` with `command_receipts`, discards operator metadata and removes `audit_ttl`. The migration locks the table while updating existing rows and rebuilding the expiry index. Live HTTP keys retain their original request fingerprints. A retry of a pre-upgrade request with a changed body can return `409`. Check the original run before issuing a new key.

Cleanup removes history and graph nodes, then marks the run with `purged_at`. The run row remains. A child may still be needed by its parent. Running attempts, outstanding compensations and steps under review can also block cleanup. Inspect these before changing retention. Never delete related rows by hand to clear a backlog.

## Limit the journal copy of attempt logs

The budget is shared by all workers and tenants in one journal. By default the coordinator starts eviction at 90% of 1 GiB and stops at or below 75%. This gap avoids starting another sweep after every write. The normal three-day expiry still applies below the threshold.

Run the following command as the journal owner with the direct connection configured. It also applies any pending journal migrations. Omitted settings keep their stored values.

```bash
QUEUECUMBER_LOG_MAX_SIZE=1GiB QUEUECUMBER_LOG_RETENTION=72h \
QUEUECUMBER_LOG_EVICTION_HIGH=90 QUEUECUMBER_LOG_EVICTION_LOW=75 \
queuecumber db migrate --schema-only
```

```sql
SELECT bytes, max_bytes, high, low, active, evicted
FROM queuecumber.log_storage;
```

The coordinator checks the byte count roughly every two seconds. It clears completed runs in this order.

1. Successful runs, starting with the oldest last log batch.
2. Cancelled runs in the same order.
3. Failed and timed-out runs.

Active attempts are protected. The coordinator skips locked rows and retries in a later sweep. It clears whole buffers in short transactions, up to 200 buffers per transaction. An empty marker remains until expiry so a delayed batch cannot restore the text. Workflow history, retries and results are independent of this policy.

The budget measures the UTF-8 bytes of JSON log entries in PostgreSQL. Bursts and protected attempts can temporarily exceed the limit. Allow additional space for row metadata, markers, indexes, dead tuples and WAL. Check actual disk consumption separately.

### Disable log storage on one worker

Set the environment variable when starting the worker. For a running worker, update its environment and restart just that worker. No migration is needed.

```bash
QUEUECUMBER_LOG_STORAGE_ENABLED=false queuecumber worker start
```

This skips buffering and journal writes for every executor on this worker. Redacted stdout and configured OTLP tracing continue. Existing logs, other workers and the shared budget are unchanged. If a workflow moves between workers, each attempt follows the policy of the worker that runs it.

To resume storage, remove the variable or set it to `true` or `1` and restart the worker. The journal must also have a positive budget. The worker accepts `true` and `false` in any letter case, or `1` and `0`. Invalid settings stop startup.

### Disable log storage across the journal

```bash
QUEUECUMBER_LOG_MAX_SIZE=0 queuecumber db migrate --schema-only
```

Restart workers after switching persistence off or on. At zero, workers skip the journal buffer and its writes. The panel hides existing logs, which remain subject to normal expiry. To resume, run the same command with a positive size such as `1GiB` and restart workers. Previously stored text can become visible again. No messages are backfilled.

In **Infrastructure**, check **Log storage**. For alerts use `queuecumber_log_storage_bytes`, `queuecumber_log_storage_max_bytes`, `queuecumber_log_eviction_active` and `queuecumber_log_eviction_failed`. Track buffers cleared with `queuecumber_log_evictions_total` and the rate between samples with `queuecumber_log_evictions_per_second`. Use the coordinator sample once per journal.

## If the table stays large

Ordinary [vacuuming](https://www.postgresql.org/docs/15/routine-vacuuming.html) makes space reusable inside a table. Check long transactions, autovacuum activity and write rate if dead tuples keep accumulating. Rehearse per-table autovacuum tuning on a copy. Measure queue latency and WAL growth under the same load. Allow backup space and test [restore](../guides/restore.md) before shortening retention.
