# Inspect a run

Start with the run ID returned by the client. The same order may have several deliberate reruns. Searching by the order number alone can lead you to the wrong history.

## Follow the timeline

1. Open the management panel, select the cluster, namespace and tenant, and open the run. Check the last synchronisation time before taking action.
2. Expand the parent to see child runs. A green parent can still have failed branches.
3. On the timeline, select an attempt with the mouse or keyboard. Compare queue time with execution time. A gap between attempts can be a retry delay.
4. Check the attempt's worker, epoch and logs. A missing log may indicate expired retention, insufficient access or dropped messages. Consult the history for the committed outcome.

## Diagnose the wait

| Symptom | Next check |
| --- | --- |
| Queued, no attempts | Active build, registered handler, queue and free pool slots |
| Waiting between attempts | Timer deadline, retry policy and rate limit |
| Worker alive, readiness returns 503 | Registration, database connection, pool warmup and drain state |
| `NEEDS_REVIEW` | [Compare the external receipt](recovery.md) before retrying |

An administrator with SQL access can inspect attempts directly. In psql set the variable with `\set run_id 'your-uuid'` first.

```sql
SELECT step_id, build, epoch, state, began_at, ended_at
FROM queuecumber.attempts
WHERE run_id = :'run_id'
ORDER BY began_at;
```

If the cluster is offline, wait for a fresh revision before issuing a mutating command. See the [CLI reference](../reference/cli.md) for a terminal session.
