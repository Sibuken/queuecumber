# How fast do background orders finish?

A customer submits an order to FastAPI. The API saves it in PostgreSQL and starts a background run. A worker fetches the ordered quantity, calls a carrier over HTTP and waits for a price. It writes the price and changes the order from `pending` to `quoted` in a single transaction.

An HTTP 202 tells the caller the orchestrator accepted the run. The order can still be waiting for a worker. For a customer waiting for the quote, look at the **time to commit**.

## Workflow ID routing and order throughput

Does the new index slow down applications that never send signals? We compared the 0.6.1 release (journal V12) with 0.7.0, which adds [signals by workflow ID](../examples/volume-events.md) (V13). Both used the same Docker ARM64 host, PostgreSQL 15.20 and one worker with two async I/O slots. Each build processed three rounds of 400 orders per scenario, with 12 clients and a 100 ms carrier delay. We excluded warmup and ran the two builds separately.

| Journal | Orders/request | Orders/s | Workflows/s | Commit p95, s | CPU ms/order | Journal CPU ms/order | Stack peak, MiB | Journal WAL KiB/workflow |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| V12 | 1 | 16.61 | 16.60 | 22.27 | 29.51 | 13.35 | 439.0 | 26.02 |
| V13 | 1 | 16.48 | 16.47 | 22.45 | 31.02 | 14.16 | 427.4 | 26.19 |
| V12 | 10 | 157.30 | 15.66 | 2.31 | 4.30 | 1.21 | 429.1 | 27.98 |
| V13 | 10 | 154.79 | 15.41 | 2.36 | 4.45 | 1.22 | 422.2 | 28.51 |

Each build completed 2,400 orders across 1,320 workflows. The candidate passed all 38 profile checks. These figures measure the whole order path. Use `make bench-workflow-signals` to measure the cost of sending signals separately.

## Comparing a PostgreSQL queue with a workflow engine

On 23 December 2026 we ran the same FastAPI order handler on Docker ARM64 with 10 logical CPUs and 11.7 GiB of RAM. Each stack had separate PostgreSQL 15.20 databases for orders and orchestration. The carrier waited 100 ms per order. The API accepted up to 12 concurrent submissions. Each run excluded 16 warmup orders.

Procrastinate defers one job per request. Queuecumber records a workflow, executes one activity and resumes the workflow. Prefect uses a separate server and a Process deployment. The same business function reads the order, calls the carrier and commits the quote. The API, Prefect and Procrastinate used Python 3.14.11. The Queuecumber worker used Python 3.15.3.

### Four processes, repeated trials

Each system handled three bursts of 100 single orders and three bursts of ten requests with ten orders each. We ran one stack at a time and repeated both Queuecumber builds in reverse order. The table pools six trials per Queuecumber build and three for Procrastinate. All 3,000 orders and 1,650 jobs or workflows completed. We checked prices, statuses, terminal IDs and exactly one carrier call per order. V8 identifies the working tree with the FIFO migration, batched ownership checks and deferred imports.

CPU is total CPU time per order in milliseconds. PG CPU covers the orchestration database alone. Peak memory is the largest simultaneous cgroup sample across the stack, including the API, carrier and both databases. The sampling window includes the final second after completion.

| System | Orders/request | Orders/s | Commit p95, ms | CPU | PG CPU | Peak MiB |
| --- | ---: | ---: | ---: | ---: | ---: | ---: |
| Queuecumber `2cffb50` | 1 | 33.27 | 2726.79 | 23.04 | 10.14 | 587.00 |
| Queuecumber V8 | 1 | 33.13 | 2716.26 | 24.76 | 10.82 | 515.62 |
| Procrastinate 3.12.0 | 1 | 33.70 | 2609.69 | 16.34 | 3.50 | 467.36 |
| Queuecumber `2cffb50` | 10 | 243.31 | 368.93 | 5.14 | 1.47 | 586.89 |
| Queuecumber V8 | 10 | 249.12 | 382.29 | 5.13 | 1.46 | 524.11 |
| Procrastinate 3.12.0 | 10 | 240.70 | 374.98 | 4.84 | 0.70 | 467.62 |

The main gain was worker memory. Peak worker usage fell from 305.73 to 238.05 MiB for singles and from 306.47 to 246.85 MiB for batches. Moving database imports into the processes that use them accounts for part of this saving. Applications that load those modules in every process can see different results.

Single-order throughput changed by −0.4% and stack CPU per order increased by 7.5%. Batch throughput rose by 2.4% and commit p95 increased by 3.6%. The ranges of individual trials overlap. These measurements do not show a consistent speedup. The largest CPU gap with Procrastinate was in the orchestration database for individual orders.

### How much does log storage cost?

On 23 December we compared three [log storage policies](../backend/maintenance.md) on the same V9 build with one worker and four activity processes. Each stack started with a fresh journal and handled two bursts of 200 orders per request size. We ran 1 GiB, 64 KiB, zero, then repeated in reverse order. All 4,800 measured orders and 2,640 workflows completed. Each row pools four bursts. The 16 warmup orders per stack are excluded.

CPU is in ms per order. PG CPU and WAL cover the journal alone. The p95 measures time to commit the quote. Memory is the peak for the stack. WAL is in KiB per completed workflow. The last two columns show total WAL divided by workflow count and the median of the four burst ratios.

| Budget | Orders/request | Orders/s | Workflows/s | p95 ms | CPU | PG CPU | Peak MiB | WAL | Median WAL |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| 1 GiB | 1 | 33.11 | 32.97 | 5479.67 | 22.71 | 10.09 | 531.53 | 27.43 | 27.22 |
| 64 KiB | 1 | 32.67 | 32.51 | 5512.60 | 23.19 | 10.32 | 532.46 | 28.14 | 28.18 |
| Off | 1 | 32.24 | 32.07 | 5562.22 | 23.23 | 9.89 | 521.39 | 24.88 | 24.87 |
| 1 GiB | 10 | 306.51 | 30.14 | 589.98 | 3.99 | 1.26 | 534.05 | 38.22 | 31.64 |
| 64 KiB | 10 | 303.34 | 29.84 | 597.84 | 4.30 | 1.56 | 530.51 | 40.33 | 35.36 |
| Off | 10 | 302.99 | 29.94 | 589.94 | 3.96 | 1.21 | 521.74 | 28.03 | 28.05 |

Turning storage off reduced median WAL per workflow by 8.6% for single orders and 11.3% for batches. Journal connections peaked at 14 instead of 15. Throughput was 2.6% and 1.1% lower. Four bursts per case provide little evidence for a speed or CPU gain. One batch burst in each storage-enabled mode reached about 59 KiB per workflow. Both are included. No journal deadlocks or temporary file writes were recorded.

Each 1 GiB run ended with 378,936 bytes in 1,368 buffers including warmup. Each 64 KiB run evicted 1,191 buffers and retained 49,029 bytes plus the markers. Both zero-budget runs left the table empty. Counts matched a separate sum of the JSON text sizes. A small budget controls retained text but adds work to clear it. These short runs do not measure disk space reclaimed after expiry.

See [all 24 bursts](https://github.com/Sibuken/queuecumber/blob/master/examples/benchmark/orders/log-storage.csv). To reproduce, run the command below twice per size with `1GiB`, `64KiB` and `0`.

```bash
make bench-orders BENCH_ARGS="--queuecumber-only --processes 4 --count 200 --repeats 2 --log-max-size 0"
```

### Short process scaling check

Each cell gives orders/s for singles and then for batches of ten. These single bursts of 40 orders check the setup. Other checks ran on the host during part of the series. Only four batch requests were available, so eight processes could never all be busy. For Prefect the process count is the flow concurrency limit.

| Processes | Queuecumber V8 | Procrastinate | Prefect Process |
| ---: | ---: | ---: | ---: |
| 1 | 8.16 / 74.44 | 9.00 / 82.24 | 0.51 / 5.27 |
| 2 | 16.02 / 137.80 | 13.13 / 102.00 | 0.59 / 4.42 |
| 4 | 32.28 / 241.74 | 32.93 / 225.13 | 1.58 / 16.82 |
| 8 | 61.63 / 210.16 | 64.59 / 226.23 | 2.29 / 21.15 |

### Slow carrier calls

With one worker process, eight async slots and a five-second carrier delay, we ran two bursts of 16 single orders per build. PostgreSQL cancellation checks fell from 294 statements to 39. Lease renewals fell from 21 to 7 statements. Each attempt still has its own token and deadline. At five seconds a job can finish just before or just after renewal, so the number of renewals varies.

Throughput stayed at 1.58 orders/s. Total CPU fell from 134.55 to 124.89 ms per order and journal CPU fell from 54.53 to 46.53 ms. Worker CPU increased from 29.74 to 32.77 ms. These measurements include frequent metrics collection. With eight orders per request, total CPU fell from 108.80 to 103.24 ms per order.

### Dispatch after an idle period

Run `make bench-claim-burst` to measure a single PostgreSQL claim with 13,000 ready commands. The polling connection first checked an empty queue ten times. The median of seven rolled-back claims fell from 8.61 to 0.31 ms on that connection and from 40.89 to 0.68 ms on a fresh one. Normal FIFO queues can use the existing due-time index directly. Queues with priority or fairness rules keep their shared cursor. These measurements exclude execution and network time.

See `examples/benchmark/orders/README.md` for the commands and `examples/benchmark/orders/queue-comparison.csv` for the measurements, including worker resources, WAL and connection counts.

## Results on 22 December 2026

Queuecumber `f89cd3a` delivered **11.4×** the single-order throughput and **11.6×** the batch throughput of Prefect 3.9.8 Process. Compared with the released tag `v0.4.1` (`44ab839`), throughput changed by **−0.29%** and **+1.34%**. Three trials per case give little evidence of a speed change between the two Queuecumber builds.

Each stack received three bursts of 400 orders for each request size, with up to 12 concurrent HTTP submissions. One request starts one workflow. The driver excluded two warmup orders per stack and waited for all work to finish between bursts. **All 7,200 orders and 3,960 workflows completed.** Every order had the expected price, status and exactly one carrier call.

| System | Orders/request | Completed workflows | Workflows/s | Orders/s | HTTP p95, ms | Commit p95, s | Commit p99, s |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| Queuecumber f89cd3a | 1 | 1200 | 14.873 | 14.883 | 36.72 | 24.94 | 26.04 |
| Queuecumber v0.4.1 | 1 | 1200 | 14.918 | 14.926 | 37.85 | 24.85 | 25.91 |
| Prefect Process | 1 | 1200 | 1.301 | 1.301 | 380.13 | 285.34 | 296.46 |
| Queuecumber f89cd3a | 10 | 120 | 13.911 | 139.592 | 81.81 | 2.63 | 2.77 |
| Queuecumber v0.4.1 | 10 | 120 | 13.730 | 137.748 | 78.16 | 2.66 | 2.81 |
| Prefect Process | 10 | 120 | 1.203 | 12.035 | 351.38 | 31.25 | 32.39 |

Order throughput uses the time from the start of each burst to the last price commit. Workflow throughput uses the last terminal record. Percentiles pool observations across three bursts. Commit latency starts at row insertion and ends with the PostgreSQL commit of the quote.

## CPU, memory and unfinished work

Peak open counts all submitted workflows still waiting or executing. CPU time per order covers the API, carrier, workers, server where applicable and both databases. The worker columns isolate the worker container including its subprocesses.

| System | Orders/request | Peak open | CPU ms/order | Mean cores | Peak MiB | Worker CPU ms/order | Worker peak MiB |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| Queuecumber f89cd3a | 1 | 398 | 44.74 | 0.633 | 523.0 | 16.59 | 251.2 |
| Queuecumber v0.4.1 | 1 | 398 | 44.25 | 0.630 | 508.6 | 16.67 | 242.2 |
| Prefect Process | 1 | 396 | 1576.27 | 2.044 | 904.8 | 1258.07 | 327.4 |
| Queuecumber f89cd3a | 10 | 40 | 7.48 | 0.720 | 523.1 | 3.29 | 240.7 |
| Queuecumber v0.4.1 | 10 | 40 | 7.78 | 0.750 | 521.4 | 3.46 | 237.2 |
| Prefect Process | 10 | 40 | 154.69 | 1.784 | 887.5 | 125.34 | 327.4 |

The driver samples every 500 ms plus Docker API time and stops one second after detecting completion. Mean CPU and WAL rates include this interval. Peak memory is the largest simultaneous sampled total excluding inactive file pages. Short peaks can be missed. The load generator and Docker daemon are excluded.

## PostgreSQL load

The orchestrator database (A) and the application orders database (B) ran on separate PostgreSQL instances. CPU is in milliseconds per order. WAL is in KiB per workflow for A, KiB per order for B. The last two columns show sampled peaks per database, excluding the monitoring connection.

| System | Orders/request | CPU A | CPU B | WAL A/workflow | A KiB/s | WAL B/order | Connections A / B | Lock waiters A / B |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| Queuecumber f89cd3a | 1 | 13.57 | 10.97 | 28.00 | 396.3 | 0.68 | 15 / 7 | 0 / 0 |
| Queuecumber v0.4.1 | 1 | 13.10 | 10.94 | 28.01 | 398.9 | 0.69 | 15 / 7 | 1 / 0 |
| Prefect Process | 1 | 49.27 | 18.99 | 220.51 | 285.9 | 0.89 | 17 / 6 | 2 / 0 |
| Queuecumber f89cd3a | 10 | 1.01 | 2.54 | 31.00 | 298.6 | 0.45 | 14 / 18 | 0 / 0 |
| Queuecumber v0.4.1 | 10 | 1.02 | 2.68 | 31.20 | 300.9 | 0.43 | 13 / 19 | 0 / 0 |
| Prefect Process | 10 | 5.22 | 3.50 | 175.92 | 202.9 | 0.66 | 16 / 13 | 0 / 0 |

On the current build, the two databases used **55%** of total CPU time for singles and **48%** for batches. The journal generated about 28 KiB per single order and 3.1 KiB per order in a batch. Faster processing can raise WAL per second even when each workflow writes less. WAL deltas include background writes on the instance.

The orders database recorded 2,590 new sessions for 1,200 singles and 1,360 for 1,200 batched orders, including probes. The example opens a connection to read each batch and another for each update. The pool experiment below measures the effect of reusing these sessions. Neither Queuecumber database reported deadlocks or temporary file writes on this build. Short lock waits can escape sampling.

## Acceptance criteria

**All 38 checks passed.** We fixed the limits in `examples/benchmark/orders/targets.json` before testing. For each metric the table compares the worst candidate round with its limit. These limits apply to this workload and host. Prefect is a measured reference.

| Metric | Single limit | Worst single | Batch limit | Worst batch |
| --- | ---: | ---: | ---: | ---: |
| Orders/s | ≥ 13 | 14.82 | ≥ 115 | 138.86 |
| Workflows/s | ≥ 12 | 14.81 | ≥ 9 | 13.84 |
| HTTP p95, ms | ≤ 150 | 44.30 | ≤ 150 | 90.05 |
| Commit p95, ms | ≤ 30000 | 24945.35 | ≤ 3500 | 2634.14 |
| CPU ms/order | ≤ 65 | 45.31 | ≤ 12 | 7.58 |
| Mean cores | ≤ 2 | 0.65 | ≤ 2 | 0.73 |
| Peak MiB | ≤ 700 | 522.99 | ≤ 700 | 523.10 |
| Journal CPU ms/order | ≤ 25 | 13.76 | ≤ 2.5 | 1.10 |
| Journal WAL KiB/workflow | ≤ 128 | 28.54 | ≤ 128 | 32.55 |
| Orders WAL KiB/order | ≤ 8 | 1.02 | ≤ 8 | 0.51 |
| Connections per DB | ≤ 50 | 15 | ≤ 50 | 18 |
| Lock waiters per DB | ≤ 5 | 0 | ≤ 5 | 0 |
| Deadlocks | ≤ 0 | 0 | ≤ 0 | 0 |
| Temporary bytes | ≤ 0 | 0 | ≤ 0 | 0 |

Five additional checks per scenario compare the pooled results with the release. Order throughput must reach 90% of the release or more. CPU per order, peak RAM, commit p95 and journal WAL per workflow may each grow by at most 20%. Missing or duplicate IDs, incorrect quotes, extra carrier calls and failed workflows invalidate a run.

## What changes with batching?

The same carrier container waits 100 ms before replying to each request. Every order gets its own HTTP call and database update. Within a batch the worker issues the calls concurrently. Two active jobs allow up to two simultaneous calls for singles or twenty for batches. Batching also shares one orchestration start across ten orders. The test measures both effects together.

Queuecumber reuses executors and has one workflow slot and two async activity slots. Prefect runs a deployment on a separate Process worker with a limit of two flows, a 100 ms poll interval and a new process per flow. The task has caching disabled. The FastAPI process never executes the flow.

The stacks ran sequentially with fresh databases on one ARM64 Docker host with 10 logical CPUs and 11.7 GiB of RAM. All used PostgreSQL 15.20 and an API with CPython 3.14.11, FastAPI 0.165.2, SQLAlchemy 2.1.10 and psycopg 3.3.10. The Queuecumber worker and carrier moved from Python 3.14.11 to 3.15.3 between builds. Prefect Process used 3.14.11 with the current carrier. These bursts compare complete stacks. They cannot isolate the scheduler or establish sustained capacity.

## Connection reuse and worker scaling

We repeated the two order scenarios on a development build with a SQLAlchemy async engine in the activity executor. The control used `NullPool`. The pooled executor retained up to four sessions with no overflow and released the read connection before the carrier call. The API kept its own pool. This comparison uses the same SQLAlchemy code on both sides. The earlier release comparison used direct psycopg connections in the activity.

With one worker and two async executors, the order database opened **92.1% fewer sessions** for single orders and **96.8% fewer** for batches. Order throughput grew by **10.7%** and **14.9%**. The peak connection count can still increase because idle connections stay open.

| Orders/request | Pool per process | Orders/s | New order DB sessions | Peak order DB connections | Order DB CPU ms/order | Stack CPU ms/order |
| ---: | --- | ---: | ---: | ---: | ---: | ---: |
| 1 | Disabled | 14.76 | 2598 | 7 | 10.75 | 45.04 |
| 1 | 4 | 16.33 | 204 | 14 | 3.56 | 34.07 |
| 10 | Disabled | 133.22 | 1364 | 15 | 3.05 | 8.64 |
| 10 | 4 | 153.09 | 44 | 13 | 0.84 | 5.36 |

### Processes or replicas?

Each row pairs two scenarios, three bursts of 400 orders each. Every async process has one slot. Each Rust worker also has a workflow executor and an isolated executor. We used fresh databases per layout and excluded 16 warmup orders. Each cell with two values lists single orders first and batches of ten second. Memory covers the whole stack. Connections refer to the journal.

| Rust workers | Async processes per worker | Orders/s | Commit p95, s | CPU ms/order | Peak MiB | Peak connections | Mean finish SQL, ms |
| ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| 1 | 1 | 8.08 / 78.28 | 46.51 / 4.77 | 45.37 / 6.20 | 451 / 451 | 16 / 13 | 2.97 / 2.13 |
| 1 | 2 | 16.33 / 153.09 | 22.56 / 2.39 | 34.07 / 5.36 | 526 / 519 | 16 / 14 | 2.89 / 2.55 |
| 2 | 1 | 16.41 / 153.80 | 22.29 / 2.41 | 38.70 / 5.62 | 664 / 652 | 23 / 19 | 3.06 / 2.36 |
| 1 | 4 | 32.87 / 313.31 | 10.87 / 1.14 | 24.12 / 3.43 | 661 / 658 | 17 / 15 | 2.74 / 2.19 |
| 4 | 1 | 33.35 / 318.38 | 10.37 / 1.09 | 32.51 / 4.74 | 1084 / 1076 | 35 / 31 | 4.03 / 3.03 |
| 1 | 8 | 68.05 / 567.04 | 4.63 / 0.56 | 19.49 / 3.82 | 935 / 938 | 20 / 17 | 2.31 / 1.90 |
| 8 | 1 | 68.10 / 531.92 | 4.30 / 0.60 | 29.40 / 5.18 | 1900 / 1893 | 59 / 55 | 6.08 / 4.36 |

All 19,200 orders and 10,560 workflows completed. The worst per-burst p99 wait for a Rust task pool slot was at most **2 µs**. Across 48 bursts there were no discarded worker pool connections, deadlocks or temporary file writes. The predeclared limits required a p99 of at most 5 ms, zero for all three counters, at least 90% of control throughput and at most 25% of the control's new order sessions.

On this host, start with one worker and several async processes if throughput and memory are the priority. Eight replicas and one eight-process worker both reached about 68 single orders/s. At eight replicas we sampled 59 journal connections and six lock waiters, compared with 20 connections and one waiter on a single worker. The two-slot release test has separate limits. Its 50-connection, five-waiter and 700 MiB budgets would be too small for eight replicas. Additional replicas can still be useful for availability across hosts.

The task pool showed little contention. The separate log pool had a p99 wait between 20 and 50 ms for single orders on one eight-process worker. Increasing the main pool size would leave the log pool unchanged. No lease renewals were observed in the measured bursts, so this test cannot assess the renewal pool under long-running activities.

The [pool histograms](../observability/metrics.md) measure time to acquire a slot. The report uses the upper edge of the percentile bucket. SQL timings include the client round trip. A low pool wait does not rule out database contention. Budget application connections separately by multiplying the number of workers, async processes and connections per process. Allow additional room for the API, monitoring and other clients.

Run the following command using the working tree. See `examples/benchmark/orders/pool-study.json` for individual checks, SQL timings and per-worker completion calls.

```bash
make bench-orders BENCH_ARGS="--pool-study"
```

### Why the journal still uses revision 7

We tested five changes to `finish` separately on PostgreSQL 15.20. They affected the attempt lock, command lookup by `ctid`, intermediate step updates, acknowledgement writes and worker notifications. We also tested the combined changes. We required higher throughput with no increase in journal CPU per completed workflow across both worker layouts and request sizes. No variant met that goal. Combining the attempt updates alone also missed a wakeup when a worker with one slot had to retry a workflow after a revision conflict.

The lock-only candidate used `FOR NO KEY UPDATE` on the attempt. It let completion proceed while another transaction held an uncommitted log insert. With revision 7, completion can wait for that transaction. The table shows **revision 7 → lock-only candidate**. Each variant ran six bursts of 400 orders per scenario in a balanced order on the same workers. Each layout used a fresh database and excluded 160 warmup orders. The worker measured `finish` including the database round trip. CPU and WAL cover the entire journal database.

| Workers × async processes each | Orders/request | Orders/s | Journal CPU ms/workflow | Mean finish, ms | WAL KiB/workflow |
| --- | ---: | ---: | ---: | ---: | ---: |
| 1 × 8 | 1 | 69.31 → 69.50 | 7.03 → 7.45 | 2.15 → 2.12 | 27.57 → 28.07 |
| 1 × 8 | 10 | 586.44 → 570.08 | 9.39 → 10.16 | 1.76 → 1.91 | 30.21 → 30.71 |
| 8 × 1 | 1 | 68.38 → 68.68 | 10.94 → 10.17 | 5.39 → 5.52 | 28.44 → 27.74 |
| 8 × 1 | 10 | 571.13 → 574.91 | 12.53 → 14.16 | 3.87 → 3.84 | 31.11 → 35.54 |

All 19,200 orders and 10,560 workflows in this comparison completed without deadlocks or discarded worker connections. Batch throughput fell by 2.8% with one worker. With eight workers it rose by 0.7%, but journal CPU per batched workflow rose by 13%. These local measurements varied across bursts. They do not establish a consistent throughput gain.

## Earlier process scaling test

One Rust worker ran with four or eight Python processes in `async_io` on a local build with batched admission. The `workflow` and `isolated` pools kept one process each. Each configuration used fresh databases and excluded 16 warmup orders. Each row covers three bursts of 400 orders. All 4,800 orders received the expected price. Speedup is relative to four processes with the same batch size.

| Orders/request | Processes | Orders/s | Speedup | Commit p95, s | CPU ms/order | Peak MiB |
| ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| 1 | 4 | 31.90 | 1.00× | 11.28 | 28.69 | 621.2 |
| 1 | 8 | 65.89 | 2.07× | 5.16 | 21.71 | 871.1 |
| 10 | 4 | 266.89 | 1.00× | 1.38 | 7.34 | 640.8 |
| 10 | 8 | 476.63 | 1.79× | 0.71 | 7.80 | 888.4 |

Eight processes improved throughput by 107% for singles and 79% for batches. Application batching changes how many orders share a workflow. The new worker can also claim several independent tasks together when multiple slots are free. Each task still has its own lease.

Run the two configurations separately. `make bench-orders-scale` also tests one and two processes. See `examples/benchmark/orders/scale-results.json` for CPU costs by container and [scaling across hosts](../deployment/scaling.md) for a test with multiple Rust workers.

```bash
make bench-orders BENCH_ARGS="--processes 4"
make bench-orders BENCH_ARGS="--processes 8"
```

## Reproduce the test

Use uv, Python 3.14 and Docker Compose v2 with a local Unix socket. From the repository root, run the current driver against two trusted local Git revisions.

```bash
make bench-orders BENCH_ARGS="--compare-to v0.4.1 --revision f89cd3a"
```

Omit `--revision` to test HEAD. Services use committed snapshots. The command writes `comparison.json` in the candidate report directory and returns a nonzero status on failure. The recorded results are in `examples/benchmark/orders/release-comparison.json`. To verify three existing directories without Docker, pass the candidate first, then the release and Prefect.

```bash
uv run --project examples --locked python -m examples.benchmark.orders.check reports/CANDIDATE reports/RELEASE reports/PREFECT
```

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
