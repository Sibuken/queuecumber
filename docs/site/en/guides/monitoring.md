# Detect a blocked event loop

An async inventory lookup starts, the worker reports `Python loop heartbeat timeout` and a Python process restarts. Look for blocking calls inside `async def` and check CPU pressure on the host.

## Inspect the worker

Run these commands on the worker host, or inside its network namespace with a suitable HTTP client. The default probe address is private.

```bash
curl -fsS http://127.0.0.1:8080/metrics
curl -fsS -o /dev/null -w '%{http_code}\n' http://127.0.0.1:8080/readyz
```

| Metric | What to look for |
| --- | --- |
| `queuecumber_loop_blocks` | Increase when the supervisor reports a loop heartbeat timeout |
| `queuecumber_restarts_total` | Executor restarts, including other kinds of process failure |
| `queuecumber_busy_slots` | Warm slots currently unavailable for another attempt |
| `queuecumber_available_slots` | Free slots advertised to the supervisor |

The supervisor waits up to two seconds for the next executor message during a call. A missed heartbeat is a symptom. The worker logs the pool and process index with the failure reason. Correlate that entry with the [attempt timeline](inspect.md), CPU throttling and the last external request. The activity's own `heartbeat_timeout` checks application progress separately.

## Correct the handler

| Inside an async activity | Change |
| --- | --- |
| `time.sleep(5)` | Use `await asyncio.sleep(5)` for a local wait. For a durable workflow delay use `await ctx.sleep(seconds=5)` in the workflow. |
| A synchronous HTTP call | Use an asynchronous client or a synchronous activity in `blocking_io` |
| A long Python computation | Move it to a synchronous activity in `isolated` |

After [changing the handler](pools.md), submit a safe test request with a fresh key. Check that the metric stops increasing and the queue age falls. A restart can leave an external write uncertain. [Reconcile it](recovery.md) before repeating it.

## Monitor across replicas

Scrape each worker's private `/metrics` endpoint with Prometheus. In Grafana, plot `increase(queuecumber_loop_blocks[5m])` per instance alongside executor restarts and busy slots. Watch for missing scrapes as well. A disconnected target cannot report its own outage. Compare with [queue reasons](queues.md) before adding workers.

Set up [Prometheus and Grafana](../observability/metrics.md) and [correlate a trace with the worker logs](../observability/traces.md).
