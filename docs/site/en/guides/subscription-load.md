# How much do managed subscriptions cost?

The candidate sustained the offered 25 workflows/s alongside 1,000 RabbitMQ messages/s. Across 39 measurement windows, workers filtered out 1,791,000 of 1,980,000 published messages. Of the 189,000 matches, 9,000 were duplicates. The journal contained exactly the 180,000 expected unique signals. We compared the actual keys with the projected keys for each window. No expected key was missing, no extra key appeared and the queues drained.

[Download all 39 measurements as CSV](../../assets/subscriptions.csv) or [configure a worker](../deployment/subscriptions.md).

## Ordinary workflows

The baseline is 0.7.2 at commit `039e69d`. The candidate adds managed subscriptions and journal migration V14. Each scenario ran three times for 300 seconds. The tables show medians and list all three workflow p99 observations. We timed each control workflow from eligibility to completion in PostgreSQL.

| Scenario | Completed/s | Workflow p99, ms | All three p99 observations, ms | Rust / Python / PostgreSQL CPU, s | Worker PSS, MiB | PostgreSQL sessions |
| --- | ---: | ---: | --- | --- | ---: | ---: |
| B0 · 0.7.2 | 25.00 | 15.945 | 15.337, 15.947, 15.945 | 6.37 / 8.74 / 61.15 | 88.9 | 23 |
| B1 · No definitions | 25.00 | 15.898 | 16.265, 15.898, 15.555 | 6.25 / 8.40 / 61.89 | 90.3 | 23 |
| B2 · One definition, empty registry | 25.00 | 16.168 | 16.275, 16.098, 16.168 | 6.39 / 8.64 / 61.34 | 93.3 | 23 |
| M · 100 queues, 1% matched | 25.00 | 12.427 | 12.427, 12.518, 12.425 | 17.57 / 5.02 / 36.28 | 113.7 | 43 |

With no definitions, the PostgreSQL session count stayed the same and total worker PSS rose by 1.4 MiB over 0.7.2. Moving from B1 to 100 active queues added 20 PostgreSQL sessions and 23.4 MiB of worker PSS.

The limits were a 5% regression for B1 throughput and p99 against B0 and a 10% p99 regression for M against B1. All passed. Throughput changed by less than 0.01%. The observed p99 fell by 0.29% and 21.83% respectively. The fixed admission rate and different mix of wake-ups limit what can be inferred. These observations establish no maximum throughput or guaranteed speedup.

## Filtering, duplicates and a slow journal

CPU is the total CPU time over 300 seconds for Rust workers, Python executors and PostgreSQL respectively. We summed proportional set sizes (PSS) across workers at the end of each window, separately for Rust and Python. Both tables show the sum of the two PSS medians.

| Scenario | Messages | Unique signals | Rust / Python / PostgreSQL CPU, s | Worker PSS, MiB | WAL, MiB | Commit p99, ms |
| --- | ---: | ---: | --- | ---: | ---: | ---: |
| I3 · 100 idle queues | 0 | 0 | 1.62 / 0.00 / 7.70 | 110.9 | 2.7 | — |
| F · Filter all | 300,000 | 0 | 22.17 / 0.00 / 5.46 | 111.4 | 2.7 | — |
| M · Mixed with workflows | 300,000 | 3,000 | 17.57 / 5.02 / 36.28 | 113.7 | 82.4 | 10.240 |
| D · 10% duplicate keys | 30,000 | 27,000 | 8.46 / 0.00 / 55.55 | 111.6 | 51.4 | 9.216 |
| P · Lock and larger bodies | 30,000 | 30,000 | 10.87 / 0.00 / 54.84 | 111.9 | 55.4 | 10.240 |

At 100 idle assignments the cluster submitted 300 renewal queries and updated 6,000 rows. Filtering 300,000 messages generated zero dispatch calls. The filtered ACK p99 was 0.224 ms. ACK timing ends at the local socket write. Commit timing covers matched deliveries only. The CSV records histogram bucket upper bounds in microseconds.

The pressure test increased bodies from 1 to 16 to 64 KiB and held a journal lock for 800 ms. The 500 ms lock timeout caused 12, 12 and 8 redeliveries. Reconciliation found exactly 30,000 distinct signals each time.

## Plan spare capacity

Rotating 20 credential versions reopened 20 channels. A broker outage left the other 50 queues running. Losing the busiest worker redistributed its readers in 29.53, 28.88 and 29.60 seconds. We allowed up to 32 assignments per worker for this test. With a limit of 20, four remaining workers can serve only 80 queues.

## Reproduce the measurements

Run `make verify-ms4` from the source checkout. We measured images `ec7d45cad6de` (0.7.2) and `754c20cadd9d` (managed subscriptions). The ARM64 Docker host ran PostgreSQL 15.20, two RabbitMQ 4.2.9 brokers and five workers running Python 3.15.3. The load generator used Python 3.14.11. Each worker had one CPU, 640 MiB of memory, one executor slot and a prefetch of one per channel. PostgreSQL had three CPUs and 2 GiB. Each broker had one CPU and 1 GiB. Workflow log storage was disabled.

The 100 queues were spread across two brokers. Each run started with a fresh journal and a 60-second warmup. The control client submitted one workflow per transaction. Across all timed windows it completed 90,000 workflows. The full command also checks recovery and wheel installation. Allow over four hours for the measurements.
