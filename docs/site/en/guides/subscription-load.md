# How much do managed subscriptions cost?

The candidate sustained the offered 25 workflows/s alongside 1,000 RabbitMQ messages/s. Across 39 measurement windows, workers filtered out 1,791,000 of 1,980,000 published messages. Of the 189,000 matches, 9,000 were duplicates. The journal contained exactly the 180,000 expected unique signals. We compared the actual keys with the projected keys for each window. No expected key was missing, no extra key appeared and the queues drained.

[Download all 39 measurements as CSV](../../assets/subscriptions.csv) or [configure a worker](../deployment/subscriptions.md).

## Ordinary workflows

The baseline is 0.7.2 at commit `039e69d`. The candidate adds managed subscriptions and journal migrations V14 and V15. Each scenario ran three times for 300 seconds. The tables show medians and list all three workflow p99 observations. We timed each control workflow from eligibility to completion in PostgreSQL.

| Scenario | Completed/s | Workflow p99, ms | All three p99 observations, ms | Rust / Python / PostgreSQL CPU, s | Worker PSS, MiB | PostgreSQL sessions |
| --- | ---: | ---: | --- | --- | ---: | ---: |
| B0 · 0.7.2 | 25.00 | 16.206 | 16.370, 15.968, 16.206 | 5.72 / 8.60 / 59.09 | 89.0 | 23 |
| B1 · No definitions | 25.00 | 15.738 | 15.637, 16.170, 15.738 | 5.67 / 8.62 / 59.70 | 89.8 | 23 |
| B2 · One definition, empty registry | 25.00 | 15.989 | 15.989, 15.997, 15.609 | 5.75 / 8.65 / 59.07 | 93.2 | 23 |
| M · 100 queues, 1% matched | 25.00 | 12.541 | 12.583, 12.541, 12.055 | 17.42 / 4.90 / 34.85 | 112.9 | 43 |

With no definitions, the PostgreSQL session count stayed the same and total worker PSS rose by 0.8 MiB over 0.7.2. Moving from B1 to 100 active queues added 20 PostgreSQL sessions and about 23 MiB of worker PSS.

The limits were a 5% regression for B1 throughput and p99 against B0 and a 10% p99 regression for M against B1. All passed. Throughput changed by less than 0.01%. The observed p99 fell by 2.89% and 20.31% respectively. The fixed admission rate and different mix of wake-ups limit what can be inferred. These observations establish no maximum throughput or guaranteed speedup.

## Filtering, duplicates and a slow journal

CPU is the total CPU time over 300 seconds for Rust workers, Python executors and PostgreSQL respectively. We summed proportional set sizes (PSS) across workers at the end of each window, separately for Rust and Python. Both tables show the sum of the two PSS medians.

| Scenario | Messages | Unique signals | Rust / Python / PostgreSQL CPU, s | Worker PSS, MiB | WAL, MiB | Commit p99, ms |
| --- | ---: | ---: | --- | ---: | ---: | ---: |
| I3 · 100 idle queues | 0 | 0 | 1.42 / 0.00 / 7.96 | 110.0 | 2.7 | — |
| F · Filter all | 300,000 | 0 | 22.39 / 0.00 / 5.70 | 111.0 | 2.7 | — |
| M · Mixed with workflows | 300,000 | 3,000 | 17.42 / 4.90 / 34.85 | 112.9 | 82.5 | 10.240 |
| D · 10% duplicate keys | 30,000 | 27,000 | 8.61 / 0.00 / 57.83 | 111.2 | 51.4 | 9.216 |
| P · Lock and larger bodies | 30,000 | 30,000 | 10.72 / 0.00 / 56.80 | 110.9 | 55.4 | 10.240 |

At 100 idle assignments the cluster submitted 300 renewal queries and updated 6,000 rows. Stable assignments triggered no further discovery queries. Filtering 300,000 messages generated zero dispatch calls. The filtered ACK p99 was 0.240 ms. ACK timing ends at the local socket write. Commit timing covers matched deliveries only. The CSV records histogram bucket upper bounds in microseconds.

The pressure test increased bodies from 1 to 16 to 64 KiB and held a journal lock for 800 ms. The 500 ms lock timeout caused 12, 8 and 8 redeliveries. Reconciliation found exactly 30,000 distinct signals each time.

## One busy Nova queue

The original measurement used one delivery in flight per AMQP channel. To measure head-of-line blocking we started a workflow for the second event, published the first event and immediately published a valid Nova notification for the waiting VM. We alternated two first events on the same queue. One was unrelated and could be ignored locally. The other matched a rule but had no active workflow.

| First event | `wait_ms` | Second event p50, ms | p95, ms | Maximum, ms |
| --- | ---: | ---: | ---: | ---: |
| Unrelated | 0 | 3.21 | 5.04 | 10.43 |
| No recipient | 0 | 3.27 | 4.79 | 6.67 |
| Unrelated | 1000 | 4.68 | 7.86 | 8.98 |
| No recipient | 1000 | 1,013.57 | 1,017.60 | 1,018.36 |

Each row covers 50 pairs after three warmups. The second message was sent within 10 ms of the first in every pair with a missing recipient and a one-second wait. In a separate burst, all 16 valid followers waited at least 1,013 ms behind one missing recipient. At zero wait the slowest of the 16 took 5.35 ms.

PostgreSQL supplied both timestamps, one just before the second publish request and the other from `signal_receipts.accepted_at`. The interval includes the local management HTTP publisher, RabbitMQ and routing up to the receipt insert. It excludes the remainder of the transaction and workflow completion. We also verified every workflow result, the number of dead letters and the unchanged consumer channel. These local measurements use synthetic Nova events.

If you can start the workflow before the external operation, keep `wait_ms=0` and configure a DLQ and replay procedure for unexpected misses. The example uses `on_invalid="reject"`. With one credit, a positive wait protects against early arrival but delays other messages on that queue. Separate streams with different latency requirements.

[Download the 232 follower timings](../../assets/subscriptions-oslo.csv). To repeat the measurement from the checkout, run

```bash
uv sync --project examples --locked
examples/.venv/bin/python -m examples.oslo.hot_queue --csv oslo-queue.csv
```

## Start behind a delayed signal in 0.9.0

A missing recipient can delay unrelated work on the same queue. We published a signal with no recipient and immediately sent an independent workflow start. With `wait_ms=500`, one credit made the start wait for the missing recipient. With four credits it committed while the signal was still pending.

| `concurrency` | Start p50, ms | Start p95, ms | Burst starts/s | WAL bytes/start |
| ---: | ---: | ---: | ---: | ---: |
| 1 (default) | 513.57 | 525.55 | 435.0 | 4,100.3 |
| 4 | 10.24 | 14.55 | 956.4 | 4,460.6 |

[Download the 40 timings](../../assets/subscription-starts.csv). Each configuration used one warmup pair and 20 measured pairs. Timing starts immediately before publishing the second event and ends when an independent PostgreSQL session sees the run, polling at 1 ms intervals. Each missing signal reached the dead-letter queue. The earlier Nova measurement uses a different publisher, payload and endpoint for timing.

The last two columns come from a separate burst of 1,000 distinct starts per configuration. We checked the committed run and key counts, distinct inputs and drained queues. Four credits delivered 2.2 times as many starts per second, with about 9% more WAL per start in this sample. WAL covers the entire test journal. Both phases used the same journal, first one credit and then four. The local ARM64 debug build ran with PostgreSQL 15, RabbitMQ 4.2 and no workflow executors. These figures measure admission only. Repeat on your hardware before [choosing a delivery limit](../deployment/subscriptions.md).

```bash
uv sync --locked --extra postgres --no-install-project
cargo build --locked -p queuecumber
.venv/bin/python -m bench.subscription_starts
```

## Plan spare capacity

Rotating 20 credential versions reopened 20 channels. A broker outage left the other 50 queues running. Losing the busiest worker redistributed its readers in 29.02, 28.55 and 29.52 seconds. We allowed up to 32 assignments per worker for this test. With a limit of 20, four remaining workers can serve only 80 queues.

## Reproduce the measurements

Run `make verify-ms4` from the source checkout. We measured images `ec7d45cad6de` (0.7.2) and `441f26ae1208` (managed subscriptions). The ARM64 Docker host ran PostgreSQL 15.20, two RabbitMQ 4.2.9 brokers and five workers running Python 3.15.3. The load generator used Python 3.14.11. Each worker had one CPU, 640 MiB of memory, one executor slot and a prefetch of one per channel. PostgreSQL had three CPUs and 2 GiB. Each broker had one CPU and 1 GiB. Workflow log storage was disabled.

The 100 queues were spread across two brokers. Each run started with a fresh journal and a 60-second warmup. The control client submitted one workflow per transaction. Across all timed windows it completed 90,000 workflows. The full command also checks recovery and wheel installation. Allow over four hours for the measurements.

## PostgreSQL cost after 0.8.0

A separate short comparison used five workers, 100 queues, two brokers and a journal limited to three CPUs and 2 GiB. Each fresh stack warmed up for 10 seconds. We compared 0.8.0 (`06d58b4`) with journal V17 and the updated worker. Each window lasted 45 seconds, or 54 seconds for owner loss. H and P show medians of three runs. Other rows have one sample per build.

| Measurement | 0.8.0 | V17 |
| --- | ---: | ---: |
| Idle · confirmed assignments / rows updated | 900 / 900 | 900 / 300 |
| Idle · WAL, MiB | 1.020 | 0.824 |
| Idle · subscription connections | 10 | 5 |
| M · 1% matched, subscription connections | 20 | 15 |
| M · workflow p99, ms | 14.42 | 14.31 |
| M · signal commit p99, ms | 11.26 | 13.31 |
| H · all matched, subscription connections | 30 | 25 |
| H · workflow p99, ms | 24.38 | 21.94 |
| H · signal commit p99, ms | 18.43 | 18.43 |
| H · PostgreSQL CPU, s | 33.26 | 33.25 |
| H · worker PSS, MiB | 120.19 | 119.83 |
| P · signal commit p99 during the lock test, ms | 294.91 | 327.68 |

In each H run, 45,000 signals reached the journal and 1,125 control workflows completed. V17 used 25 subscription connections during the burst and 10 after cooldown. The smaller number of lease updates reduced idle WAL by 19%. With all messages matching, WAL fell by only 0.2%. The M and P results show that fewer connections can coincide with longer commit tails.

In M and H the publishers offered 1,000 messages/s while the control client submitted 25 workflows/s. All messages matched in H. In P we held a journal lock for 800 ms at 100 messages/s. Commit p99 is the upper histogram bound for successful attempts. It excludes time before receipt and time spent on earlier attempts. The owner transfer took 25.83 s on 0.8.0 and 16.72 s on V17. The remaining lease at failure affects this value.

[Download the short runs as CSV](../../assets/subscriptions-v17.csv). The file includes two discarded configurations. At two and three delivery connections the H commit p99 rose to 40.96 and 24.58 ms respectively. The selected worker keeps four delivery slots plus one for control. Connection counts are snapshots. The H cooldown sample counts subscription connections after 22 seconds without new publications. Empty cells indicate unavailable measurements. `pg_pct` is the mean share of the three-CPU allocation. Worker memory is the combined Rust and Python PSS.

To run one short pass on the current checkout, use a fresh output directory.

```sh
make bench-subscriptions MS_MATRIX=reports/ms4/quick BENCH_ARGS="--quick --modes I3 M P R-owner H"
```
