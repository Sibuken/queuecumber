# How fast do background orders finish?

A customer submits an order to FastAPI. The API saves it in PostgreSQL and starts a background run. A worker fetches the ordered quantity, calls a carrier over HTTP and waits for a price. It writes the price and changes the order from `pending` to `quoted` in a single transaction.

An HTTP 202 tells the caller the orchestrator accepted the run. The order can still be waiting for a worker. For a customer waiting for the quote, look at the **time to commit**.

## Results

Queuecumber processed **13.9×** as many single orders per second and **13.0×** as many orders in batches of ten as the recorded Prefect Process baseline. The original ratios were 9.8× and 10.7×.

On 21 December 2026 we repeated only the Queuecumber side using a local build with the updated PostgreSQL scheduler. The Prefect rows come from the original separate server and Process worker. We recomputed that report from the saved raw rounds. Each engine accounts for 2,400 verified orders and 1,320 successful runs. Every order received the expected price, reached `quoted` and made exactly one carrier call. Latencies are p50 / p95 / p99.

| Engine | Orders per request | Orders/s | HTTP 202, ms | Time to commit, s |
| --- | ---: | ---: | ---: | ---: |
| Queuecumber | 1 | 14.761 | 17.34 / 36.88 / 86.84 | 13.19 / 25.15 / 26.30 |
| Prefect Process | 1 | 1.065 | 301.75 / 569.10 / 711.19 | 183.24 / 345.90 / 367.35 |
| Queuecumber | 10 | 135.947 | 22.81 / 95.25 / 101.71 | 1.47 / 2.72 / 2.85 |
| Prefect Process | 10 | 10.492 | 332.06 / 558.56 / 614.27 | 20.18 / 35.43 / 38.62 |

| Engine | Orders per request | Orders/s by burst | Carrier HTTP p50, ms |
| --- | ---: | ---: | ---: |
| Queuecumber | 1 | 14.745 / 14.577 / 14.967 | 105.31 |
| Prefect Process | 1 | 1.12 / 1.06 / 1.02 | 108.04 |
| Queuecumber | 10 | 136.98 / 134.68 / 136.21 | 104.15 |
| Prefect Process | 10 | 10.09 / 10.99 / 10.44 | 112.34 |

Each combination covers three bursts of 400 orders. For single orders the driver sends 400 requests per burst. For batches it sends 40 requests with ten orders each. Each request starts one workflow or flow. The client keeps up to 12 requests in flight, replenishing them as soon as the API responds. The queue drains between bursts. Both tests excluded two warmup orders per engine. The original test alternated engines. The repeat started only the Queuecumber stack.

- **Orders/s** divides the total number of orders by the sum of burst durations. Each burst starts immediately before submission and ends at the last committed status change. Use these numbers to estimate how long a backlog takes to drain.
- **HTTP** covers the client round trip to 202. **Time to commit** starts at the initial insert and ends at the commit of the status update. Both timestamps for the latter come from the orders database, using `clock_timestamp()` and `pg_xact_commit_timestamp(xmin)`. These intervals overlap. Do not add them.
- Percentiles use the nearest rank over all measured requests for HTTP and over all orders for commits. The p95 is the time by which 95% of the observations have finished.

## CPU and memory

| Engine | Orders per request | CPU ms/order | Mean cores | Peak MiB |
| --- | ---: | ---: | ---: | ---: |
| Queuecumber | 1 | 45.96 | 0.65 | 502.6 |
| Prefect Process | 1 | 1966.70 | 2.09 | 904.4 |
| Queuecumber | 10 | 7.83 | 0.75 | 519.7 |
| Prefect Process | 10 | 193.98 | 1.97 | 912.9 |

CPU ms per order by service. The orchestration database is the Queuecumber journal or the Prefect metadata store.

| Engine | Batch | FastAPI | Orders DB | Carrier | Worker | Orchestration DB | Prefect Server |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| Queuecumber | 1 | 2.62 | 9.99 | 0.74 | 15.23 | 17.39 | — |
| Prefect Process | 1 | 19.40 | 26.92 | 0.59 | 1511.09 | 69.45 | 339.24 |
| Queuecumber | 10 | 0.39 | 2.63 | 0.28 | 3.34 | 1.19 | — |
| Prefect Process | 10 | 1.87 | 4.83 | 0.45 | 152.45 | 7.43 | 26.95 |

## What changed for Queuecumber?

Throughput rose by 41.5% for singles and 20.8% for batches. Journal CPU time per order fell by 78.0% and 76.4%, respectively. The two activity processes each completed 600 orders per scenario. The p95 time to commit a batch order fell from 3.28 s to 2.72 s, while p95 HTTP acknowledgement time rose from 79.86 ms to 95.25 ms. See [horizontal scaling](../deployment/scaling.md) for a separate test with multiple supervisors.

| Orders/request | Previous orders/s | New orders/s | Previous journal CPU ms/order | New journal CPU ms/order |
| ---: | ---: | ---: | ---: | ---: |
| 1 | 10.429 | 14.761 | 78.89 | 17.39 |
| 10 | 112.578 | 135.947 | 5.06 | 1.19 |

The driver samples Docker counters for FastAPI, the orders database, the carrier and the active orchestration stack. Queuecumber includes the worker and journal database. Prefect includes its server, metadata database and Process worker with all subprocesses. The load generator and inactive orchestrator are excluded.

CPU time per order sums the CPU time used across these containers and divides it by completed orders. Average cores divide total CPU time by elapsed resource sampling time. The resource window extends to one second after all runs reach a successful terminal state. Memory is the largest simultaneous sum sampled every half second plus API overhead, excluding inactive file pages. Short peaks can be missed.

## What changes with batching?

The same carrier container waits 100 ms before replying to each request. Every order gets its own HTTP call and database update. Within a batch the worker issues the calls concurrently. Two active jobs allow up to two simultaneous calls for singles or twenty for batches. Batching also shares one orchestration start across ten orders. The test measures both effects together.

Queuecumber reuses executors and has one workflow slot and two async activity slots. Prefect runs a deployment on a separate Process worker with a limit of two flows, a 100 ms poll interval and a new process per flow. The task has caching disabled. The FastAPI process never executes the flow.

Both runs used FastAPI 0.165.2, CPython 3.14.11, SQLAlchemy 2.1.10, psycopg 3.3.10 and PostgreSQL 15.20. These figures describe bursts on one shared ARM64 Docker host with 10 logical CPUs and 11.7 GiB of RAM. A separate PostgreSQL soak ran during the original comparison only. Its counters are excluded, but contention can affect elapsed time. The test does not determine sustained capacity or isolate the cost of the scheduler.

## How many Python processes should a worker use?

One Rust worker ran with four or eight Python processes in `async_io` on a local build with batched admission. The `workflow` and `isolated` pools kept one process each. Each configuration used fresh databases and excluded 16 warmup orders. Each row covers three bursts of 400 orders. All 4,800 orders received the expected price. Speedup is relative to four processes with the same batch size.

| Orders/request | Processes | Orders/s | Speedup | Commit p95, s | CPU ms/order | Peak MiB |
| ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| 1 | 4 | 31.90 | 1.00× | 11.28 | 28.69 | 621.2 |
| 1 | 8 | 65.89 | 2.07× | 5.16 | 21.71 | 871.1 |
| 10 | 4 | 266.89 | 1.00× | 1.38 | 7.34 | 640.8 |
| 10 | 8 | 476.63 | 1.79× | 0.71 | 7.80 | 888.4 |

Eight processes improved throughput by 107% for singles and 79% for batches. Application batching changes how many orders share a workflow. The new worker can also claim several independent tasks together when multiple slots are free. Each task still has its own lease. The two-process Prefect comparison above used the earlier scheduler. These rows measure process scaling within Queuecumber.

Run the two configurations separately. `make bench-orders-scale` also tests one and two processes. See `examples/benchmark/orders/scale-results.json` for CPU costs by container and [scaling across hosts](../deployment/scaling.md) for a test with multiple Rust workers.

```bash
make bench-orders BENCH_ARGS="--processes 4"
make bench-orders BENCH_ARGS="--processes 8"
```

## Reproduce the test

Use Python 3.14 and Docker Compose v2 with a local Unix socket. From the repository root, run the following command.

```bash
make bench-orders BENCH_ARGS="--queuecumber-only --count 400 --batch 10 --concurrency 12 --delay-ms 100 --repeats 3"
```

Open `summary.json` in the printed report directory. To recompute the tables from the raw rounds, use that directory in place of `reports/RUN`.

```bash
uv run --project examples --locked python -m examples.benchmark.orders.report reports/RUN
```

Omit `--queuecumber-only` to run both engines. The repeat (`qcordersfd49224a52fc`) used a locally modified 0.3.0 binary. Its summary is in `examples/benchmark/orders/queuecumber-results.json`. The original Queuecumber 0.2.0 and Prefect 3.9.8 comparison (`qcorders5bf1b3f8fe32`) is in `examples/benchmark/orders/results.json`. The repeat used `http.client` for the carrier request. The original used `urllib.request`. Background load also differed, so these runs cannot isolate the effect of PostgreSQL optimizations.

The API commits before submitting work so that both backends use the same handoff. A crash in that gap can leave an order without a run. For production delivery across databases, see the [transactional outbox](../backend/outbox.md).

## Eight slots in one worker

To calibrate [automatic sizing](../deployment/scaling.md), we compared four fixed layouts at the same `async_io` capacity. Each scenario ran twice with 200 orders per burst on ARM64 Docker with 10 logical CPUs and 11.7 GiB of RAM. The carrier waited 100 ms. The workflow and isolated pools kept one process each. We excluded warmup and reconciled 3,200 orders and 1,760 runs without gaps or duplicates.

| Processes × slots | Single orders/s | Orders/s in batches of 10 | Worker peak MiB |
| --- | ---: | ---: | ---: |
| 8 × 1 | 66.60 | 361.30 | 600.8 |
| 4 × 2 | 65.09 | 341.13 | 357.4 |
| 2 × 4 | 64.36 | 195.12 | 239.4 |
| 1 × 8 | 64.67 | 112.16 | 180.0 |

Moving from 8 × 1 to 4 × 2 reduced the worker container's peak memory by 40% and batch throughput by 6%. The planner therefore prefers 4 × 2 for eight slots when memory permits. These are short trials on a local build after 0.4.1. Each batch fans out up to ten requests through a thread pool. Other handlers may perform differently. Reproduce the measurements from the project root and compare with `examples/benchmark/orders/slot-results.json`.

```bash
for n in 8 4 2 1; do
    make bench-orders BENCH_ARGS="--processes $n --slots-per-process $((8 / n)) --count 200 --repeats 2"
done
```
