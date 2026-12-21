# Inspect a run

Start with the run ID returned by the client. The same order may have several deliberate reruns. Searching by the order number alone can lead you to the wrong history.

## Find the run

Open **Runs** in the [management panel](../deployment/access.md). Select the cluster, namespace and tenant in the top bar. Check the last sync time next to **Online** before taking action.

![Runs in demo / cloud / shop showing a batch and a single order](../../assets/panel/runs.png)

In this example, both runs succeeded. Expand **+** next to `orders.batch.v1` to [find the failed child](coordination.md). To investigate why the single order took seven seconds, click `orders.fulfill.v1` and check the full run ID.

## Follow the timeline

On **Graph**, compare the time spent waiting with the time spent running. Step `s1` waited 0.30 seconds in the queue. Step `s2` took 4.20 seconds, including a two-second **Retry** delay between attempts.

![Timeline showing two attempts to read stock followed by one attempt to prepare the label](../../assets/panel/timeline.png)

Select **Attempt 1** under `s2` to investigate the first failure. Compare its [logs and trace](../observability/traces.md) with **Attempt 2**. A missing log may indicate expired retention, insufficient access or dropped messages. Check **History** for the committed outcome.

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
