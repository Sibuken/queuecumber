# Inspect a run

Start with the run ID returned by the client. The same order may have several deliberate reruns. Searching by the order number alone can lead you to the wrong history.

## Find the run

Open **Runs** in the [management panel](../deployment/access.md). Select the cluster, namespace and tenant in the top bar. Check the last sync time next to **Online** before taking action.

![A successful batch with one failed child and a separate successful order](../../assets/panel/runs.png)

In this example, both runs succeeded. Expand **+** next to `orders.batch.v1` to [find the failed child](coordination.md). To investigate why the single order took seven seconds, click `orders.fulfill.v1` and check the full run ID.

If **Latest error** appears, check the step and error code. **Next retry** shows when that step will be tried again. Use **View attempt** to open its details.

Choose **Copy link** to share the selected run, tab or attempt. The link includes the scope and list filters. It contains no API key or workflow input. The recipient needs their own access. Use the browser's Back button to return to the expanded list.

## Find work that needs attention

Open **Attention** in the sidebar. Each entry opens its own page. On narrow screens, choose a page from the **Attention page** menu. You only see pages your key can access.

The menu refreshes its counters once a minute while visible. A badge of **100+** means at least 100 entries. **Run errors** counts a batch once even if several children failed. **No executor** counts queue, pool and reason combinations.

![Attention menu with Run errors showing one failed child of orders.batch.v1](../../assets/panel/attention.png)

| Page | What to check |
| --- | --- |
| Run errors | Expand a successful batch to find failed children before retrying them. |
| Needs review | Open a run and inspect the interrupted step or compensation. |
| History divergence | Compare the workflow build with the commands in the recorded history. |
| Effect reviews | [Verify the external result](recovery.md) before recording a decision. |
| Delivery failures | Check the receiving endpoint for notifications that exhausted their retries. |
| No executor | Check the [queue](queues.md), route, build and worker pool. |
| Overdue drains | Inspect active attempts before stopping a worker. |

Use the back link above the run details to return to the same page.

## Check infrastructure

Open **Infrastructure** in the sidebar. On a narrow screen, use **Infrastructure page**. The menu shows only the pages available to your [API key](../deployment/access.md) for this cluster and namespace. When you switch between **Attention** and **Infrastructure**, each remembers the page you last opened.

![Infrastructure menu with Queues showing three causes of delay](../../assets/panel/infrastructure.png)

| Page | What to check |
| --- | --- |
| Active build | Compare the build ID and generation with the [deployment](deploy.md) you expect. |
| Workers | Check the queue, build and readiness for each session. Verify the session ID before you [drain a worker](../deployment/shutdown.md). |
| Capacity | Compare busy and free slots with the size and age of the backlog in each pool. |
| Queues | Find the oldest waiting [commands](queues.md) and check the cause of the delay. |
| Limits | If a queue reports `QUOTA`, compare the number of used slots with the configured capacity. |
| Log storage | Check [log volume and eviction thresholds](../backend/maintenance.md) if older logs have disappeared. |

### Is a pool saturated?

Open **Infrastructure → Capacity**. If the oldest eligible command keeps waiting longer and there are no free slots, check the worker pool. If slots are free, use **Queues** to check rate limits, locks and build compatibility. Pending commands include future work. Age starts when a command becomes due and its retry delay has elapsed.

![The isolated pool has four busy slots and 14 pending commands](../../assets/panel/capacity.png)

The browser samples the current namespace every 15 seconds while this page is visible. The graphs keep up to 15 minutes in memory. Gaps indicate missing samples. Reloading the tab or changing scope clears the samples.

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
