# Compare four FastAPI request paths

[Examples](../README.md) · [Background order load test](orders/README.md) · [Results and system comparison](comparison.md)

```sh
make bench-examples
make bench-examples BENCH_ARGS="--count 70 --concurrency 1 --delay-ms 10 --repeats 3 --sustained-seconds 20"
make bench-examples BENCH_ARGS="--count 48 --concurrency 4 --delay-ms 100 --repeats 3 --sustained-seconds 15"
```

Run on an idle host; the driver refuses contaminated hosts (`loadavg1_per_cpu > 0.35`, `fsync_canary_ms > 20`, or `pressure_io_avg60 > 5`) unless `--allow-loaded` is passed (`examples.stack check` sets it automatically for CI). [One Uvicorn process](api.py) receives every request. Each path waits for the [same carrier quote](../from_prefect/job.py). The client verifies the returned label against a unique order ID.

If the journal volume is only visible inside Docker’s VM or host permissions prevent access, use `--allow-loaded` for a smoke run. The report flags the missing fsync check and stores `null` for the unavailable latency.

All durable engines run on PostgreSQL 15 with matched execution concurrency:

| POST route | Execution |
| --- | --- |
| /run/prefect_warm | Prefect flow/task executed inside the FastAPI process, backed by local Prefect server + PostgreSQL 15 |
| /run/prefect | Deployment on a separate [Process worker](https://docs.prefect.io/v3/concepts/workers) (`--limit` = concurrency), local Prefect server + PostgreSQL 15 |
| /run/queuecumber | PostgreSQL 15 journal, separate Docker worker (`workflow` = `async_io` = concurrency, `isolated` = 1), LISTEN with polling fallback |
| /run/temporal | Temporal server (`temporalio/auto-setup:1.29.7`) with PostgreSQL 15 (`temporal-db`), separate async Python worker (`max_concurrent_activities` = concurrency) |

This compares end-to-end integrations. Prefect uses a process pool named `quotes`, polls every 100 ms, spawns a subprocess per flow with an uncached task, persists results to shared local storage, and polls for completion every 50 ms. Queuecumber reuses pre-warmed Python pool processes and waits for results via LISTEN with polling fallback. The API reports observed wait modes per request, including `immediate` when the result was ready on the first read. The report aggregates modes across measured requests, excluding warmups. Temporal runs one async Python worker process connected to the PostgreSQL-backed Temporal server and awaits `handle.result()` over gRPC. Measurements include scheduling, process startup (for Prefect Process) and result retrieval. No route returns early with 202.

[The driver](run.py) skips two warmups per route, runs `repeats` whole rounds with rotated route order, and follows with a per-route sustained window (`--sustained-seconds`). During each sustained window, [memory.py](memory.py) samples host process-tree memory (`VmRSS + VmSwap` via Linux `/proc`, RSS only via `ps` on macOS) and container memory (`docker stats --no-stream` + Linux cgroup v2 `memory.swap.current`) every 0.5 s to report peak MiB per engine (excluding the shared FastAPI process) plus full component peaks. Peaks use complete snapshots for each metric. When the host cannot see Docker’s cgroups, the sampler reads the swap counter inside each container. Missing Linux process or container swap counters make their respective swap-inclusive measurements unavailable. Missing measurements appear as `null` in JSON and unavailable in the report. Disabling sustained load disables peak sampling. A failed request stops the run and leaves the status incomplete. Output files:

- `samples.jsonl` with individual measurements in milliseconds (tagged with `run`).
- `benchmark.json` with versions, host guard checks, memory breakdowns, sustained throughput, and nearest-rank p50, p95 and p99 (per repeat and aggregate).
- `comparison.md` with the summary table. Start and finish are relative to request dispatch; work is the time inside the carrier function; HTTP uses the client's monotonic clock through response receipt.

Start and finish assume a local Docker host. Ten PostgreSQL probes estimate its clock offset using the shortest round trip; half that round trip estimates uncertainty at calibration. Compare HTTP first and repeat the run before interpreting small differences.

## Interpret the CPU scaling report

Run `make bench-scaling BENCH_ARGS="--scenario mixed"` to submit a finite CPU batch and measure I/O alongside it. Each rate uses the interval from the first submission commit to the last workflow close for that workload. The `io_by_cpu_window` groups separate I/O that finished within the CPU window (`during`), crossed its end (`crossing`) or started afterwards (`after`). An empty group has no latency percentiles. Overlap with the batch does not guarantee that all CPU slots were busy.

Each job uses the executing thread's CPU clock. The worker cgroup counter also covers the supervisor and any in-container sampling overhead. The memory sampler takes an initial reading, then waits 250 ms between probes. Short bursts may have only the initial reading.

For `--scenario cross-engine`, check `memory_scope` before comparing results. Queuecumber reports sampled worker peaks. Temporal records the runner and activity processes after the batch, then samples the server and database separately after the runner exits. These snapshots cannot establish a simultaneous stack peak.
