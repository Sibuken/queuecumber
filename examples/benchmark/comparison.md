# FastAPI shipment benchmark results

Each [FastAPI request](api.py) waits for the same carrier quote. All durable engines (Prefect, Queuecumber, Temporal) run on **PostgreSQL 15** with matched execution slots (`workflow = async_io = concurrency`, `isolated = 1` for Queuecumber; `--limit = concurrency` for Prefect; `max_concurrent_activities = concurrency` for Temporal). `direct` was removed because an in-process coroutine with no durable state is not a fair comparison.

Start and finish measure elapsed time to entry and exit of the carrier function. Work measures the function itself. HTTP covers full round-trip through response receipt. Sustained req/s counts completions inside the standalone window per route (in-flight requests at deadline are discarded). Peak RAM (MiB) is sampled every 0.5 s during the sustained window, includes swap (`VmRSS + VmSwap` / cgroup v2 `memory.swap.current`), and excludes the shared FastAPI process.

Raw outputs: [2026-12-21-conc1-delay10](results/2026-12-21-conc1-delay10/benchmark.json) and [2026-12-21-conc4-delay100](results/2026-12-21-conc4-delay100/benchmark.json).

## 10 ms × concurrency 1 (70 × 3 = 210/route, sustained 20 s)

| Route | Start p50 | Work p50 | Finish p50 | HTTP p50 | HTTP p95 | HTTP p99 | Sustained req/s | Peak RAM (MiB) |
|---|---:|---:|---:|---:|---:|---:|---:|---:|
| prefect_warm | 42.267 | 10.084 | 52.366 | 73.913 | 88.167 | 96.900 | 13.95 | 376.13 |
| prefect | 1228.851 | 10.087 | 1238.932 | 1290.924 | 1363.032 | 1411.653 | 0.65 | 628.33 |
| queuecumber | 28.598 | 10.087 | 39.178 | 62.263 | 73.226 | 91.154 | 16.45 | 243.64 |
| temporal | 61.204 | 10.091 | 71.291 | 112.626 | 136.150 | 155.073 | 8.50 | 442.55 |

## 100 ms × concurrency 4 (48 × 3 = 144/route, sustained 15 s)

| Route | Start p50 | Work p50 | Finish p50 | HTTP p50 | HTTP p95 | HTTP p99 | Sustained req/s | Peak RAM (MiB) |
|---|---:|---:|---:|---:|---:|---:|---:|---:|
| prefect_warm | 100.577 | 100.623 | 200.828 | 222.546 | 244.331 | 258.210 | 21.20 | 362.79 |
| prefect | 1474.750 | 100.157 | 1574.912 | 1645.448 | 1751.113 | 1779.608 | 2.33 | 910.94 |
| queuecumber | 53.606 | 100.553 | 154.125 | 190.447 | 212.517 | 224.555 | 22.13 | 625.71 |
| temporal | 135.653 | 100.626 | 236.693 | 310.169 | 376.796 | 421.441 | 13.40 | 364.43 |

## Peak RAM breakdown (MiB)

| Scenario | Route | Engine peak | Components |
|---|---|---:|---|
| 10 ms × 1 | prefect_warm | 376.13 | `prefect_server` 259.12, `prefect_db` 117.02 |
| 10 ms × 1 | prefect | 628.33 | `prefect_server` 260.48, `prefect_worker` 245.99, `prefect_db` 126.08 |
| 10 ms × 1 | queuecumber | 243.64 | `worker` 176.72, `journal` 67.01 |
| 10 ms × 1 | temporal | 442.55 | `temporal` 228.21, `temporal_db` 140.29, `temporal_worker` 78.01 |
| 100 ms × 4 | prefect_warm | 362.79 | `prefect_server` 259.22, `prefect_db` 103.57 |
| 100 ms × 4 | prefect | 910.94 | `prefect_worker` 550.36, `prefect_server` 261.09, `prefect_db` 110.34 |
| 100 ms × 4 | queuecumber | 625.71 | `worker` 525.86, `journal` 100.14 |
| 100 ms × 4 | temporal | 364.43 | `temporal` 147.25, `temporal_db` 137.14, `temporal_worker` 80.50 |

Shared FastAPI process peak memory was 198.71–198.76 MiB (10 ms × 1) and 203.13–203.20 MiB (100 ms × 4).

## Key observations

- **Fastest and highest throughput in both scenarios:** Post-#23 Queuecumber beats every other route — including in-process `prefect_warm` — on Start p50, Finish p50, HTTP p50/p95/p99, and sustained throughput (16.45 req/s at 10 ms × 1 vs 13.95 `prefect_warm`, 8.50 Temporal, 0.65 Prefect Process; 22.13 req/s at 100 ms × 4 vs 21.20 `prefect_warm`, 13.40 Temporal, 2.33 Prefect Process).
- **Adaptive result polling (#23):** Switching Queuecumber from fixed 50 ms polling to a 5 ms fast phase (first 300 ms on an `AUTOCOMMIT` connection) cuts `finish → HTTP` overhead at 10 ms × 1 from ~70 ms to ~23 ms (`finish` p50 39.2 ms, `http` p50 62.3 ms).
- **Memory scaling trade-off:** At concurrency 1, Queuecumber uses the least RAM (243.64 MiB vs 442.55 MiB Temporal / 628.33 MiB Prefect Process). At concurrency 4 (`workflow=4, async_io=4, isolated=1`), Queuecumber's worker container grows from 176.72 MiB to 525.86 MiB because each pool slot runs in a separate CPython process, whereas Temporal's single async Python worker stays flat (78.01 → 80.50 MiB; engine peak 364.43 MiB).
- **Prefect Process cold start:** `prefect_warm` isolates engine overhead inside the API process (73.9 ms / 222.5 ms HTTP p50); the ~1.2–1.5 s jump in `prefect` comes from spawning a subprocess per flow.

## Reproduce and verify

Run from the repository root (see [README.md](README.md) for host guard and sampling details):

```sh
make bench-examples BENCH_ARGS="--count 70 --concurrency 1 --delay-ms 10 --repeats 3 --sustained-seconds 20"
make bench-examples BENCH_ARGS="--count 48 --concurrency 4 --delay-ms 100 --repeats 3 --sustained-seconds 15"
```

Measured on December 21, 2026 from clean commit `9df8fb4` (`dirty: false`, rebased on `f8b4aac` with #23):

- Host: Linux 7.3.9 x86_64, 16 CPUs. Guard at start: `loadavg1_per_cpu` 0.191 / 0.1781, `fsync_canary_ms` 5.27 / 5.017 ms (end: 5.402 / 10.089 ms), `pressure_io_avg60` 2.45 / 3.38.
- Software: CPython 3.14.11, PostgreSQL 15.20, FastAPI 0.165.2, Uvicorn 0.58.0, SQLAlchemy 2.1.10, Prefect 3.9.8, Temporal `auto-setup:1.29.7` / `temporalio` 1.38.0, Queuecumber 0.4.0 (+ #23).
- Clock uncertainty estimate: ±0.020 ms (10 ms × 1) and ±0.019 ms (100 ms × 4).
- Verification: all 1,416 measured samples (840 + 576) have unique order IDs; nearest-rank p50/p95/p99 recomputed from `samples.jsonl` match `benchmark.json` exactly. All 354 Prefect Process runs had distinct PIDs separate from the worker PID; all Temporal activities ran inside the recorded worker PID; Queuecumber reused 1 warm worker PID (conc 1) and 4 warm worker PIDs (conc 4).

## Choosing an execution model

| System | Execution model | Recovery | Example use |
|---|---|---|---|
| [Queuecumber](../../docs/adr/003-workflow.md) | Python workflows and activities, Rust worker and PostgreSQL | History replay, leases and [review of uncertain effects](../../docs/site/en/guides/recovery.md) | Start fulfillment from a [transactional outbox](../fastapi_sqlalchemy/api.py) |
| [Prefect](https://docs.prefect.io/v3/concepts/deployments) | Python flows and tasks on configurable infrastructure | Retries and configurable [persistence and caching](https://docs.prefect.io/v3/advanced/results) | Schedule data pipelines and [request input](https://docs.prefect.io/v3/advanced/interactive) |
| [Temporal](https://docs.temporal.io/temporal-service) | Workflows, [activities](https://docs.temporal.io/activities), service and workers | Replay from [event history](https://docs.temporal.io/workflow-execution/event) and activity retries | Coordinate a long-running process with [signals and updates](https://docs.temporal.io/develop/python/message-passing) |
| [Celery](https://docs.celeryq.dev/en/stable/getting-started/backends-and-brokers/index.html) | Tasks, workers, broker and optional result backend | [Acknowledgment and retry settings](https://docs.celeryq.dev/en/stable/userguide/tasks.html) affect redelivery | Dispatch background jobs and compose [chains and groups](https://docs.celeryq.dev/en/stable/userguide/canvas.html) |
