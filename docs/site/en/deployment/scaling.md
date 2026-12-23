# Size workers and control concurrency

Start with the [reason for queueing](../guides/queues.md). If eligible work is waiting for slots and the oldest wait keeps growing, add capacity in the affected pool. A rate limit or a lock calls for a different response.

## Plan capacity automatically

Automatic sizing is available from version 0.5.0. Once you have [installed the journal and catalog](../backend/migrations.md), use the same environment and container limits as the worker. With no `QUEUECUMBER_POOLS` variable the worker chooses a layout from the registered handlers, CPU and available memory. Setting it to `auto` has the same effect. Set it to `'{}'` to restore one dedicated process per pool and disable automatic adjustments.

```bash
unset QUEUECUMBER_POOLS
queuecumber worker plan
queuecumber worker plan --json
queuecumber worker start
```

The preview reads the configured journal without registering a worker, launching Python executors or claiming tasks. It shows which limits applied, estimated memory, the maximum slots per pool and an equivalent fixed configuration. Startup recalculates the plan because available memory can change. Copy the printed JSON into `QUEUECUMBER_POOLS` to freeze the process layout and disable automatic adjustments.

For a shared machine, give each worker its own budget. Two workers reading the same limits can each allocate the whole allowance. These optional values can only lower the detected ceilings.

```bash
export QUEUECUMBER_CPU_LIMIT=4
export QUEUECUMBER_MEMORY_LIMIT=2GiB
export QUEUECUMBER_POOLS='{"workflow":1,"isolated":"auto","async_io":{"processes":2,"slots":1}}'
```

This example tunes only the compute pool. In a partial JSON configuration, omitted pools keep one process. A fixed count of zero reserves memory for one lazy executor. Without `auto`, the worker keeps manual capacity even if the estimate exceeds the suggested budget.

### How the worker chooses a layout

On Linux the supervisor checks CPU affinity, cpusets, fractional quotas and remaining memory in visible cgroup v1 or v2 ancestors. The estimate discounts inactive file cache using the local cgroup’s `inactive_file` (v2) or `total_inactive_file` (v1). The supervisor compares the full charge with `memory.high` and also checks available host memory. On macOS it uses available parallelism and free plus inactive pages. A CPU cap is a planning input. Use container or OS limits to enforce resource isolation.

The worker reserves 20% of available memory. It estimates 64 MiB for supervisor growth, 128 MiB per Python process including the first slot and 32 MiB for each additional slot. A shared process counts once. With all four pools, four CPUs and 2 GiB available, the plan uses seven Python processes and 17 slots. Its estimate is 1,280 MiB.

| Processes | Slots per process | Total slots |
|---|---|---:|
| 2 shared | 1 workflow and 4 async I/O | 10 |
| 2 blocking I/O | 2 threads | 4 |
| 3 isolated | 1 | 3 |

When both `workflow` and `async_io` are automatic, they share event loops unless the configuration already specifies a `shared` group. Each loop has one workflow slot. The planner aims for up to two async slots per CPU, capped at eight. It uses up to one loop per two cores rounded up, with at most four loops. It tries fewer processes with the same async capacity before reducing concurrency. Pin either pool to keep them separate. A partial JSON layout never pulls a fixed, omitted or lazy pool into an automatic group.

The planner reserves the minimum for all pools and up to four async slots before expanding `isolated` to 75% of CPU capacity, rounded down with a minimum of one and a maximum of 16 processes. Each isolated slot always has its own process. Blocking I/O uses up to two dedicated processes with up to two threads each. Unknown memory or a cgroup memory pressure signal keeps automatic pools at the minimum. Startup reports a shortfall if the minimum exceeds a known budget.

Concurrent async activities share one event loop and process resources. Give each task a separate database session. Pin one slot per process when a handler can block the loop or needs exclusive state. A batch of ten orders can start ten external requests **per slot**. Limit external requests and application connections separately. Compare the [eight-slot measurements](../guides/order-load.md) before scaling up.

### Keep imports in the process that needs them

Each Python executor imports the module named by `QUEUECUMBER_APP`. An import at the top of that module can load a database driver into every process, including those that only run CPU tasks.

- Keep the registry, handlers and their input and output types available when the module loads. The SDK inspects type annotations during registration.
- If only the producer needs SQLAlchemy, import it in the client entry point as in [labels.py](https://github.com/Sibuken/queuecumber/blob/master/examples/labels.py).
- If only async activities use the database, import the driver and create the engine inside `@app.lifespan(pool="async_io")`. Dispose of the engine when the lifespan exits. The worker opens the resource before advertising the executor as ready. A process that also handles workflows shares this cost.

To check the effect on Linux, compare the sum of `Pss` from `/proc/<pid>/smaps_rollup` for the supervisor and its executors. Measure after startup, under load and after the queue drains. Keep the slot count and workload fixed. Check throughput, CPU time per workflow and p95 latency alongside memory.

### What the default costs

We ran three rounds with a single worker, PostgreSQL 15, CPython 3.15 and a 4 CPU, 3 GiB limit per container. This application uses three pools and has no isolated activities. Each workflow calls an async activity and a blocking activity, each waiting 10 ms. The table shows medians at up to 64 concurrent workflows.

| Policy | Python processes | Slots | Workflows/s | p95 ms | Peak worker PSS MiB |
|---|---:|---:|---:|---:|---:|
| Previous default, equivalent to `{}` | 3 | 3 | 61.56 | 1,020 | 158 |
| Previous `auto` | 7 | 11 | 68.75 | 1,009 | 343 |
| Current default | 4 | 14 | 109.33 | 651 | 206 |

The smallest fixed layout used less memory. The new default reduced memory relative to the previous automatic plan and completed more workflows per second. CPU costs depend on the workload. For the CPU case, PostgreSQL used 24.9% more CPU time per completion than with the previous automatic plan. See `bench/memory.md` for all four workloads and reproduction commands.

### What changes while running

The supervisor samples its own and executor CPU time and resident memory about every five seconds. Two consecutive samples near the CPU or memory limit halve the affected automatic targets, with a floor of one. In-flight work keeps its lease. The worker waits for capacity before taking more work. Under sustained memory pressure, the supervisor also drains surplus idle processes even when other processes in the pool are busy.

After about a minute without tasks in a pool, the worker keeps one active slot and drains surplus idle processes. A shared process can drain only when every slot is idle and the other warm processes can cover both pools. Demand in either pool can wake the whole process. Each pool still has its own admission limit. When demand returns, three consecutive saturated samples with enough resources and a responsive journal double the target up to the initial ceiling. Growing from one to eight slots takes nine such samples, roughly 45 seconds plus startup and scheduling time. After a reduction due to resource pressure, growth is limited to one slot per three healthy saturated samples. Starting executors count toward the target and receive work only after warm-up. Check `queuecumber_paused_slots`, `queuecumber_busy_slots` and `queuecumber_available_slots` together.

In a local Docker test with four CPUs, 2 GiB and PostgreSQL 15, we let the async pool shrink to one slot, then submitted eight workflows whose activities waited for a shared release signal. We measured from the first submission until all eight activities were running. Doubling the target took 45.9 seconds. Adding one slot at a time took 106.5 seconds on the same setup. Each policy was tested once. Short tasks can finish before the pool reaches its ceiling.

The supervisor backs off at 95% of the CPU budget, at 90% of the initial memory budget in summed process RSS, when available memory drops below 10% of its initial budget or when the cgroup reaches `memory.high`. Growth requires CPU and summed RSS below 80%, at least 20% memory available when measurable and a successful scheduler scan under 100 ms. With an explicit memory budget and no system memory reading, the supervisor still checks RSS. RSS can count shared pages more than once. The scan time is a local signal and does not measure the total load of PostgreSQL.

Restart the worker to recalculate the ceiling after a resource change. Automatic sizing leaves the replica count and the PostgreSQL connection pool unchanged.

## Count the slots

For an application with handlers in all four pools, set the following variable in the worker shell.

```bash
export QUEUECUMBER_POOLS='{"workflow":1,"async_io":2,"blocking_io":1,"isolated":1}'
```

One worker now has five executor processes, one slot each. Three replicas offer six asynchronous activity slots and three isolated slots. The remaining slots handle workflows and blocking I/O. Tasks cannot borrow a different pool's free slots. The number of connections inside a Redis pool does not increase this concurrency.

- In a JSON layout, omitted pools used by the catalog get one process. Only name pools used by registered handlers.
- A count of zero creates one lazy slot. Its first job starts the executor. A live supervisor is still required.
- Fixed layouts allow 32 slots per named pool across all processes and 64 slots per worker, including lazy slots. Automatic expansion stops at 32 total slots.

If five slots in the same pool stay busy and each attempt takes 0.2 seconds on average, that pool can finish about 25 attempts per second before overhead. Measure tail latency, retries and CPU saturation under your workload. For CPU work, start with the available core budget. For I/O, measure downstream connection waits.

## Configure a shared process manually

For a catalog with three pools, this layout offers 20 slots in nine Python processes. One process runs four workflow slots and eight async slots. Eight independent processes handle blocking activities.

```bash
export QUEUECUMBER_POOLS='{"shared":{"processes":1,"pools":{"workflow":4,"async_io":8}},"blocking_io":8}'
```

Each entry in `shared.pools` sets the number of slots **per process**. Multiply by `processes` to check the pool limit. Zero processes schedules one lazy process. Omit the shared pools from the top level and keep `isolated` separate. The worker keeps each pool's capacity separate even when its handlers share an event loop.

If a handler blocks the loop, sibling slots can miss heartbeats. A crash or forced exit interrupts every slot in that process. Use separate processes for CPU-heavy Python code and activities that need fault isolation. More threads in one interpreter can help with blocking I/O. They cannot provide the same CPU parallelism on standard CPython.

In four local trials on CPython 3.15 with four CPUs and PostgreSQL 15, the example above reduced median peak worker PSS from 799 to 436 MiB compared with a 14-process worker on commit `f25b397`. Mixed throughput was 148 vs 149 workflows/s. The CPU workload had a higher p95, 462 vs 404 ms. Keeping the 14-process layout on the new build gave 369 ms with 669 MiB on the CPU workload. For CPU-sensitive deployments, start with the dedicated layout below and measure the latency of your handlers.

```bash
export QUEUECUMBER_POOLS='{"workflow":4,"async_io":{"processes":2,"slots":4},"blocking_io":8}'
```

A follow-up with two shared processes, two workflow slots and four async slots per process kept all eight blocking processes. Peak PSS fell about 39% against a fresh baseline. CPU throughput rose 8.9%, but throughput with 16 KiB payloads fell 6.4%. Reproduce both experiments with `bench/memory.md` in the repository.

On glibc, `QUEUECUMBER_MALLOC_TRIM=1` enables idle trimming. Try it separately from `PYTHONMALLOC=malloc` and `MALLOC_ARENA_MAX=2`. Lower idle memory can come with higher peak memory and lower throughput. Measure both under realistic allocation churn.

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

For `N` supervisors sharing one PostgreSQL journal, budget up to `N × QUEUECUMBER_DB_POOL_SIZE` query connections and `3 × N + 2` direct connections. With eight replicas and the default pool of eight, that is 64 query and 26 direct connections. Count both builds during a rollout and leave extra room for reconnects. See [connection settings](../reference/configuration.md).

Multiply replicas by processes that open a pool and by the per-process limit, including overflow. Three replicas with two async executors and four connections each can open 24 connections to that dependency. An equally sized replacement doubles the peak to 48. Add API, relay, journal queries, listeners, monitoring, migration and administrative headroom separately.

Change one setting, warm the new group and compare throughput and queue age under the same arrival rate. [Drain](shutdown.md) excess sessions before reducing replicas. To remove the last supervisor, configure an independent [Compose watcher](compose.md) or [KEDA trigger](kubernetes.md).
