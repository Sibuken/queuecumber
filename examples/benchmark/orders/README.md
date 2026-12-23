# Background order processing under load

See the [measured comparison](../../../docs/site/en/guides/order-load.md), [release comparison](release-comparison.json), [original comparison](results.json), [Queuecumber repeat](queuecumber-results.json) and [process scaling data](scale-results.json).

Run from the repository root with Python 3.14, uv and Docker Compose v2 on a local Docker context with a Unix socket. Use a disposable machine with enough space for the images and PostgreSQL volumes. All published ports bind to localhost. The resource sampler reads only the benchmark containers through the host Docker API.

```sh
make bench-orders
# Repeat only the Queuecumber side with the same slots and two warmup orders
make bench-orders BENCH_ARGS="--queuecumber-only"
# Short functional check
make bench-orders BENCH_ARGS="--count 10 --batch 5 --concurrency 4 --repeats 1"
```

[FastAPI](api.py) commits the orders, submits a single durable run per request and returns HTTP 202 after the orchestrator acknowledges submission. The single-order client sends one item in the array. The batch client sends ten. The two commits are independent. If the API crashes between them, the request can be stranded. For reliable production submission see the [transactional outbox example](../../fastapi_sqlalchemy/README.md).

- The [Queuecumber workflow](workflow.py) schedules an async activity on a separate worker with two async slots.
- The [Prefect deployment](deployment.py) runs on a separate Process worker. Its limit is two flows and it polls the server every 100 ms. Each subprocess runs an uncached task.
- Both call the [same implementation](jobs.py). It reads the saved quantities, issues one HTTP POST per order to the [carrier](carrier.py), waits for a quote and commits the price and `quoted` status together. A batch performs the calls concurrently. This allows up to 20 outstanding carrier calls for batches of ten and two for singles.
- The carrier runs in its own container. It waits 100 ms per request by default. Change the simulated service time with `--delay-ms`.

The [driver](run.py) warms up each backend with two orders. It runs each of the four cases three times with 400 orders and at most 12 outstanding HTTP submissions. The default two-engine mode alternates the order of the engines. A new request can start as soon as another returns 202. Each case drains before the next case starts.

## Measure the cost of storing logs

Run each budget in a fresh journal. Repeat in reverse order to reduce the effect of host drift.

```sh
for size in 1GiB 64KiB 0 0 64KiB 1GiB; do
    make bench-orders BENCH_ARGS="--queuecumber-only --processes 4 --count 200 --repeats 2 --log-max-size $size" || exit 1
done
```

The default budget holds this workload. A 64 KiB budget forces eviction. Zero keeps stdout enabled and skips journal storage. After the measured rounds the runner checks the usage counter against the actual JSON text size. It also checks for an empty buffer table at zero. Inspect `logs.json` in the printed directory. Its counters include warmup. A marker is an evicted buffer with no log text.

[Recorded bursts](log-storage.csv) list one row per timed round and batch size. Columns starting with `run_final_` repeat the same snapshot for each stack. Count it once per run. CPU time and peak memory include the API, worker, carrier and both databases. The journal columns refer only to the workflow database.

## Compare process counts with Procrastinate

Run each engine separately on the same host. Each command creates a new Compose project, starts only the selected backend and prints its report directory. Use the same order count, request size, concurrency, delay and number of trials in every comparison.

```sh
for n in 1 2 4 8; do
    for engine in queuecumber procrastinate prefect; do
        make bench-orders BENCH_ARGS="--${engine}-only --processes $n --count 40 --repeats 1" || exit 1
    done
done
```

This short run checks the whole path and includes just four ten-order requests per configuration. For repeated measurements, change the last two flags to `--count 100 --repeats 3`. Explicit process counts use 16 warmup orders. The default profile and release gates still use Queuecumber and Prefect.

- Queuecumber uses one supervisor with N async executors plus its workflow and isolated pools. A workflow schedules one activity and resumes to record the result.
- [Procrastinate](queued.py) uses N long-lived Python processes in one container. Each owns a PostgreSQL connector and its own business connection pool. Each submission defers one job. The benchmark reads the job ID and the deferred, started and succeeded events from its own database.
- Prefect uses a deployment, a separate server and a Process worker with a concurrency limit of N. Each run starts a new process. N is a maximum, so a four-request burst can use at most four processes.

All three use the same carrier and order processing code. Compare orders/s and time to commit for the business outcome. A Procrastinate job and a replayable Queuecumber workflow provide different recovery guarantees. These benchmarks do not submit multiple independent workflow runs using `Client.start_many`.

To measure cancellation polls and renewals during slow HTTP calls, run this separate profile and inspect `sql` in the [verified report](report.py).

```sh
make bench-orders BENCH_ARGS="--workers 1 --processes 1 --slots-per-process 8 --delay-ms 5000 --count 16 --batch 8 --repeats 2"
```

To isolate PostgreSQL dispatch, run `make bench-claim-burst`. It polls an empty queue ten times, enqueues 5,000 commands, then grows the backlog to 13,000. It checks the oldest command and rolls back each claim. Read `claim-burst.json` in the printed directory for execution times and shared block accesses. The median budget of 1,024 block accesses applies separately to the polling and fresh connections.

The [December queue comparison](queue-comparison.csv) includes one row per layout and request size. The `short` rows cover the process sweep. The `repeat` and `reverse` rows are separate runs of three trials on four processes, with the two Queuecumber builds tested in both orders. The `long` rows use the slow carrier profile. V8 identifies the working tree with the FIFO claim migration. The baseline uses the same benchmark driver over commit `2cffb50`. Each row includes the run directory name for local reconciliation.

## Check a candidate against a release

Use two trusted local Git revisions. The driver archives the committed sources and builds each stack from its own snapshot. Local edits to the applications are excluded. The same driver measures the release, candidate and Prefect Process sequentially in three separate Compose projects, each with fresh databases. The Prefect services use the candidate's application code. The comparison needs no PyPI release.

```sh
make bench-orders BENCH_ARGS="--compare-to v0.4.1 --revision f89cd3a"
```

Omit `--revision` to use the current commit. Set the workload and budgets in [targets.json](targets.json) **before** launching. Arrays list the single-order limit first and the batch limit second. The three reports must agree on the profile, targets, Docker capacity, API dependencies and PostgreSQL version. Changing a limit after a run invalidates the comparison. The check applies to Queuecumber. Prefect is a measured reference.

- Every round must pass the absolute limits. The report shows the worst round for each metric. The CPU budget uses CPU time per order and mean cores across the active stack. The memory budget uses its largest simultaneous sampled total.
- Relative limits compare the pooled candidate results with the release. Throughput must reach at least 90% of the release. CPU per order, peak memory, commit p95 and journal WAL per workflow may increase by at most 20%.
- Submission errors, missing terminal records, incorrect orders or duplicate calls invalidate the run. A completed comparison writes `comparison.json` in the candidate report directory and returns a nonzero exit code for a failed budget. Docker does not enforce these limits as runtime quotas.

To collect the three inputs separately, use `--queuecumber-only --revision v0.4.1`, `--queuecumber-only --revision f89cd3a` and `--prefect-only --revision f89cd3a`. To recheck the original measurements without running containers, supply the directories in the order shown below.

```sh
uv run --project examples --locked python -m examples.benchmark.orders.check \
  reports/CANDIDATE reports/RELEASE reports/PREFECT > comparison.json
```

### Reading the counters

One workflow represents one accepted HTTP request. Workflow throughput uses the time from the start of each burst to the last terminal timestamp. `peak_open` reconstructs accepted but unfinished runs from submission and completion timestamps. `queue_ms` measures submission to the engine's first start timestamp. Queuecumber may subsequently wait for an activity slot. Order latency uses the business commit instead.

The sampler reads each PostgreSQL instance independently. It uses WAL insertion positions, cumulative database counters and client activity snapshots. Deltas exclude idle gaps between rounds. The report divides WAL bytes and CPU time by the full sampling window (including the final second) for KiB/s and mean cores. Compare these with the per-order values to distinguish database load over time from the cost of processing one order. WAL includes all writes on the dedicated instance. Transaction and session counters can include health checks, probes and connection cleanup. A rollback is not evidence of a failed workflow. Database counters can lag recent activity. Lock waiters and concurrent sessions are sampled peaks excluding the sampler. Short waits can fall between samples. Deadlocks and temporary file bytes use cumulative counters.

## Verify the results

The command prints the report directory. Replace the path below with that directory.

```sh
uv run --project examples --locked python -m examples.benchmark.orders.report reports/qcordersYOUR_RUN
```

The [report](report.py) rejects incomplete runs, missing or duplicate IDs and discrepancies between the raw rounds and summary. The driver requires every orchestrator run to succeed. It checks every price, status and carrier call count. Each raw round includes HTTP samples, committed rows and [container measurements](resources.py). Percentiles pool observations across rounds. Throughput divides the number of orders by the sum of burst durations, from the database clock immediately before sending requests to the last status commit. Latency from insertion to commit uses PostgreSQL timestamps on the orders database. HTTP latency uses the client monotonic clock.

CPU time includes all processes in the active containers, including the Prefect subprocesses. The driver samples memory every 500 ms plus Docker API overhead, subtracts inactive file pages and reports the largest observed simultaneous total. The resource window ends one second after every workflow reaches its terminal state. The client, Docker daemon and inactive backend are excluded. Look at each service separately in the component breakdown. PostgreSQL shared buffers and cache growth can affect memory results.

## Measure the PostgreSQL pools

Run the [pool study](pool-study.json) from a working tree containing the instrumented worker. The driver creates a fresh Compose project for each layout. It runs eight layouts in sequence, collects three bursts per request size and exits with a nonzero status if a [limit](pool-targets.json) fails.

```sh
make bench-orders BENCH_ARGS="--pool-study"
# Run a single layout with four async executors in one Rust worker
make bench-orders BENCH_ARGS="--workers 1 --processes 4"
# Keep four slots and spread them across four workers
make bench-orders BENCH_ARGS="--workers 4 --processes 1"
# Disable application pool reuse in the two-process control
make bench-orders BENCH_ARGS="--workers 1 --processes 2 --order-pool-size 0"
```

The [application code](jobs.py) uses a SQLAlchemy async engine with psycopg. Each Queuecumber executor opens its engine in the [pool lifespan](workflow.py) and disposes it at shutdown. Each Prefect Process task creates and disposes an engine in its own event loop. Both release the read connection before waiting on HTTP. The default engine retains up to four connections with no overflow. A zero limit selects SQLAlchemy `NullPool` for the control. FastAPI has its own engine. The earlier release comparison used the committed application versions with direct psycopg connections.

`--workers` enables [per-worker metrics](../../../docs/site/en/observability/metrics.md) and Queuecumber-only mode. Each sampler reads the worker's local HTTP endpoint via a randomly assigned loopback port. CPU and memory include all worker containers. The report sums per-worker counter differences and cumulative bucket counts across bursts before computing percentiles. Values in `p50_us`, `p95_us` and `p99_us` are upper bounds in microseconds. A null value means no samples or a percentile above the last finite bucket. SQL timings include client and network time. `finish_calls_by_worker` counts SQL calls, including activity completions. Process IDs can repeat across containers.

The final `pool-study.json` is written in the control directory. To recheck the measurements without Docker, pass the eight printed report directories in any order.

```sh
uv run --project examples --locked python -m examples.benchmark.orders.pool_study \
  reports/CONTROL reports/P1 reports/P2 reports/P4 reports/P8 \
  reports/W2 reports/W4 reports/W8
```

## Scale the activity pool inside one worker

```sh
make bench-orders-scale
# Or choose a single pool size
make bench-orders BENCH_ARGS="--processes 4"
```

These runs submit only to Queuecumber. Each pool size gets fresh databases, a single Rust worker container, one workflow process and one isolated process. Only the number of Python processes serving the `async_io` pool changes (1, 2, 4 or 8). The launcher writes the Compose override in the report directory and checks the registered slots. Sixteen warmup orders are excluded. Both the single and batch scenarios use the same workload as the comparison. Both `--processes` and `--queuecumber-only` skip Prefect Server, its database and its Process worker. The API rejects Prefect requests before saving orders in these modes.

The report counts distinct PIDs that committed prices. Compare `orders_by_process` with the configured capacity and `components.worker` with the full stack totals. Increasing concurrency can raise PostgreSQL costs and memory use without a proportional improvement in throughput.

## Compare layouts with eight slots

Use `--slots-per-process` to change concurrency within each async executor. The total must fit the 16-slot pool limit. The benchmark checks the advertised capacity before submitting work and records processes and slots separately. To repeat [the recorded trials](slot-results.json), run the following from the repository root.

```sh
for n in 8 4 2 1; do
    make bench-orders BENCH_ARGS="--processes $n --slots-per-process $((8 / n)) --count 200 --repeats 2"
done
```

These trials use fixed layouts to compare memory and throughput. They do not measure adjustments during a running workload.
