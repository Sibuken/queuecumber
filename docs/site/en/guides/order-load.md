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

The following scaling results come from Queuecumber 0.2.0. Repeat them on your deployed build before choosing a pool size.

One Queuecumber container ran one Rust worker. Only the number of Python processes in the `async_io` pool changed. Both `workflow` and `isolated` kept one process. Each configuration started with fresh databases. We checked the registered slots and excluded 16 warmup orders. Only Queuecumber received orders in these series.

Each row covers three bursts of 400 orders. All 9,600 orders received the expected price. In every configuration the number of distinct process IDs writing prices matched the pool size. Speedup is relative to one process at the same batch size.

| Orders/request | Processes | Orders/s | Speedup | Commit p95, s | CPU ms/order | Peak MiB |
| ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| 1 | 1 | 7.06 | 1.00× | 53.39 | 101.00 | 590.3 |
| 1 | 2 | 12.59 | 1.78× | 34.94 | 90.64 | 721.3 |
| 1 | 4 | 21.43 | 3.04× | 23.33 | 87.48 | 1016.4 |
| 1 | 8 | 17.30 | 2.45× | 23.59 | 109.66 | 1459.8 |
| 10 | 1 | 62.07 | 1.00× | 6.06 | 17.39 | 565.8 |
| 10 | 2 | 117.89 | 1.90× | 3.15 | 16.29 | 723.6 |
| 10 | 4 | 205.50 | 3.31× | 1.78 | 17.11 | 1037.1 |
| 10 | 8 | 162.89 | 2.62× | 2.39 | 20.23 | 1473.9 |

**Four activity processes delivered the highest throughput on this host.** Going from four to eight reduced throughput by 19% for singles and 21% for batches. Peak memory across the active stack grew by about 440 MiB in both cases. For single orders the journal database used 82.7 CPU ms per order with eight processes, up from 61.9 with four.

The load was uneven across the eight processes. For single orders the busiest process handled 254 and the least busy handled 50. With four processes the range was 297 to 307. The measurements do not identify a single cause. Start with four for this workload and repeat the test against your own database and downstream service.

To reproduce the best measured configuration, set the following variable on one worker.

```bash
export QUEUECUMBER_POOLS='{"workflow":1,"async_io":4,"isolated":1}'
```

The following command tests all four sizes independently. The two-process row comes from this separate experiment, so its numbers can differ from the earlier comparison.

```bash
make bench-orders-scale
```

See `examples/benchmark/orders/scale-results.json` for orders per process and per-container costs. Run a single configuration with `make bench-orders BENCH_ARGS="--processes 4"`.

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
