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

## Scale across hosts

Suppose orders arrive at 120/s. Each order needs one external HTTP request lasting 200 ms on average. That activity consumes 24 slots at full utilization. At a planning target of 75% utilization, allow 32 `async_io` slots, or eight replicas with four slots each. A ninth replica keeps that capacity if one host running one replica fails. Measure workflow and other activity pools separately. Include retries and fan-out when counting attempts per order. A downstream limit of 80 requests/s would still cap the service at 80 orders/s.

1. Point every replica at the same journal. Use the same catalog, active build and `QUEUECUMBER_QUEUE` for replicas sharing work. Give each supervisor a separate process and health endpoint. Spread replicas across failure domains.
2. Start with two replicas if you need automatic takeover. Add processes to a pool while the host has CPU, memory and connection headroom. Add replicas on other hosts for isolation or more capacity. A single supervisor can run several processes but they share its failure domain.
3. At a fixed input rate, watch [available slots, queue age and timer lag](../observability/metrics.md), PostgreSQL CPU, WAL, lock waits and end-to-end p99. If the oldest eligible work keeps waiting while the relevant pool is full, add replicas gradually. If slots stay free, inspect [routing and limits](../guides/queues.md). If PostgreSQL saturates, check query cost and connection queues before adding workers.
4. Repeat with representative bursts and one replica offline. Keep the smallest group that meets the latency target during both tests. Scale in only after a sustained quiet period, and drain each removed replica.

### What changes when a replica joins

Each worker claims tasks directly from PostgreSQL. A new command sends a hint to at most one matching session with apparent capacity. The worker checks the journal again on slot release, reconnect and at least once per second during normal operation. Losing a hint can add a polling interval. The locked claim still enforces routing and quotas. The supervisor combines already available slots in one pool into requests for up to four tasks. It never waits to fill a batch. Each task keeps its own lease. A queue and pool with normal priority and no fairness keys can skip locked runs independently. If any registered handler on that route defines a priority or fairness key, all workers use a shared cursor for that route. This preserves the weighted start order even when some classes are temporarily idle.

PostgreSQL elects one coordinator per journal through a session advisory lock. It handles schedules, timers, expired leases, retention and global metrics. Other workers try to take over once per second after PostgreSQL releases the lock. A lost network connection may take longer to detect. Keep `QUEUECUMBER_LISTEN_DSN` on a direct session. Transaction pooling is suitable for `QUEUECUMBER_DSN`. With no supervisors, maintenance stops until a worker starts.

Check `sum by (journal) (queuecumber_coordinator)` across all replicas. Expect one after startup or failover. Sum process slots and use `max` for shared queue gauges. Check for missing scrape targets before interpreting a zero.

## Read a scaling test

A local test on PostgreSQL 15.20 on 21 December 2026 ran empty workflows at 128 submissions/s for one minute after one minute at 64/s. Each replica count used a fresh database. The last column covers both minutes, including timer probes. CPU is the mean of six container samples and uses one core as the unit.

| Replicas | Completed/s | PostgreSQL CPU, cores | End-to-end p99, ms | Commits in the 128/s trial | Attempts per replica over both trials |
| ---: | ---: | ---: | ---: | ---: | ---: |
| 2 | 127.67 | 0.280 | 85.58 | 62,601 | 5,728–5,840 |
| 4 | 127.67 | 0.316 | 206.61 | 63,325 | 2,813–2,949 |
| 8 | 127.67 | 0.344 | 22.52 | 63,839 | 1,391–1,484 |

All groups kept up with the offered load. In the four-replica run, 284 of the 316 workflows taking over 50 ms started during the same three seconds. A separate four-replica repeat reached 127.67/s with p99 of 17.64 ms. Repeat each configuration before sizing production for a latency target. Use this example to compare overhead at a fixed arrival rate. An empty workflow cannot predict the capacity of your order handlers. Run `make bench-postgres-scale` from the repository root with Docker and the development dependencies to repeat the test.

## Measure capacity with queued work

Run `make bench-capacity` with Docker and the development dependencies. Each replica uses the release build with one workflow slot and two async slots. A fresh PostgreSQL 15.20 journal serves each replica count. These short trials used the same ARM64 Docker host as the fixed-rate test. The first table includes submission and final drain. The generator submits eight workflows whenever space is available. The limit is a ceiling on unfinished runs, so a fast worker group may never fill the window.

| Workflow | In-flight limit | 4 replicas, runs/s | 8 replicas, runs/s |
| --- | ---: | ---: | ---: |
| Return the input | 32 | 1,075.63 | 1,164.16 |
| Return the input | 128 | 975.92 | 1,202.72 |
| Wait 100 ms in an activity | 64 | 74.38 | 147.51 |

Eight replicas have 16 async slots. With one 100 ms wait per run, the ideal upper bound is 160 runs/s before scheduling overhead. Doubling the replicas nearly doubled throughput for this workload.

To isolate processing speed, the last profile commits 256 empty workflows together. It repeats this eight times. The rate below divides 2,048 completions by the total time from each submission commit to its final result commit. Use `make bench-capacity BENCH_ARGS="--workflow-slots 2 --workers 4 8 8 4"` for two workflow slots per replica and a repeat in reverse order. These runs used the default priority without fairness keys.

| Admission | Workflow slots per replica | 4 replicas, runs/s | 8 replicas, runs/s |
| --- | ---: | ---: | ---: |
| Previous single claim with shared cursor | 2 | 539.37 | 545.24 |
| Independent claims, separate management notifications | 2 | 901.92 | 918.59 |
| Independent claims, coalesced notifications | 2 | 1,395.44 | 1,580.46 |
| Independent claims, coalesced notifications | 1 | 1,108.77 | 1,352.31 |

For each two-slot configuration with independent claims, we ran four and eight replicas, then repeated in reverse order. We divided total completions by total drain time. With coalesced notifications, adding four replicas increased throughput by 13%. These short runs also showed higher CPU time per workflow with more replicas. Start small and compare the oldest eligible wait and the completion rate under your own workload.

Concurrent writers can share a management notification. The UI may need to wait for the next one-second refresh. History and outbox writes still commit with each change. The [FastAPI order test](../guides/order-load.md) varies the number of Python processes inside one Rust worker.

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

For `N` supervisors sharing one PostgreSQL journal, budget up to `N × QUEUECUMBER_DB_POOL_SIZE` query connections and `3 × N + 1` direct connections. With eight replicas and the default pool of eight, that is 64 query and 25 direct connections. Count both builds during a rollout and leave extra room for reconnects. See [connection settings](../reference/configuration.md).

Multiply replicas by processes that open a pool and by the per-process limit, including overflow. Three replicas with two async executors and four connections each can open 24 connections to that dependency. An equally sized replacement doubles the peak to 48. Add API, relay, journal queries, listeners, monitoring, migration and administrative headroom separately.

Change one setting, warm the new group and compare throughput and queue age under the same arrival rate. [Drain](shutdown.md) excess sessions before reducing replicas. To remove the last supervisor, configure an independent [Compose watcher](compose.md) or [KEDA trigger](kubernetes.md).
