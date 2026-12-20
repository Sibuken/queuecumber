# Size workers and control concurrency

Start with the [reason for queueing](../guides/queues.md). If eligible work is waiting for slots and the oldest wait keeps growing, add capacity in the affected pool. A rate limit or a lock calls for a different response.

## Count the slots

For an application with handlers in all four pools, set the following variable in the worker shell.

```bash
export QUEUECUMBER_POOLS='{"workflow":1,"async_io":2,"blocking_io":1,"isolated":1}'
```

One worker now has five executor processes, one slot each. Three replicas offer six asynchronous activity slots and three isolated slots. The remaining slots handle workflows and blocking I/O. Tasks cannot borrow a different pool's free slots. The number of connections inside a Redis pool does not increase this concurrency.

- Omitted pools used by the catalog get one process. Only name pools used by registered handlers.
- A count of zero creates one lazy slot. Its first job starts the executor. A live supervisor is still required.
- The worker accepts up to 16 processes per pool and 32 slots in total, including lazy slots.

If five slots in the same pool stay busy and each attempt takes 0.2 seconds on average, that pool can finish about 25 attempts per second before overhead. Measure tail latency, retries and CPU saturation under your workload. For CPU work, start with the available core budget. For I/O, measure downstream connection waits.

## Keep limits close to the scarce resource

```python
from queuecumber import App

app = App("cloud")


@app.workflow(
    name="warehouse.sync.v1",
    concurrency_key=lambda warehouse: warehouse,
    concurrency_limit=3,
    limit_name="warehouse-sync",
)
async def refresh(warehouse: str) -> str:
    return warehouse
```

This workflow admits up to three runs for each warehouse key under the named limit. A `lock_key` guards exclusive resources. Select `lock_mode="WAIT"` to queue conflicts or `"REJECT"` to refuse them. Use `ctx.gather(..., concurrency=4)` to bound a single batch. To pace calls across replicas, register `app.rate_policy` and acquire the matching permit in the activity. See [the scheduling examples](https://github.com/Sibuken/queuecumber/blob/master/examples/scheduler/__init__.py).

## Budget connections during a rollout

Multiply replicas by processes that open a pool and by the per-process limit, including overflow. Three replicas with two async executors and four connections each can open 24 connections to that dependency. An equally sized replacement doubles the peak to 48. Add API, relay, journal queries, listeners, monitoring, migration and administrative headroom separately.

Change one setting, warm the new group and compare throughput and queue age under the same arrival rate. [Drain](shutdown.md) excess sessions before reducing replicas. To remove the last supervisor, configure an independent [Compose watcher](compose.md) or [KEDA trigger](kubernetes.md).
