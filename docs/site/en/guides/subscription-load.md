# How much do managed subscriptions cost?

The candidate sustained the offered 25 workflows/s alongside 1,000 RabbitMQ messages/s. Across 39 measurement windows, the journal contained exactly the 180,000 expected unique signals. We compared the actual keys with the projected keys for each window. No expected key was missing, no extra key appeared and the queues drained.

[Download all 39 measurements as CSV](../../assets/subscriptions.csv) or [configure a worker](../deployment/subscriptions.md).

## Ordinary workflows

The baseline is 0.7.2 at commit `039e69d`. The candidate adds managed subscriptions and journal migration V14. Each cell below shows the median across three windows, except the column listing individual p99 observations. We timed each control workflow from eligibility to completion in PostgreSQL.

| Scenario | Completed/s | Workflow p99, ms | All three p99 observations, ms | Worker PSS, MiB | PostgreSQL sessions |
| --- | ---: | ---: | --- | ---: | ---: |
| B0 · 0.7.2 | 25.00 | 16.074 | 17.309, 16.074, 15.861 | 88.6 | 23 |
| B1 · No definitions | 25.00 | 15.493 | 15.493, 15.714, 15.080 | 89.3 | 23 |
| B2 · Empty registry | 25.00 | 15.728 | 15.801, 15.690, 15.728 | 92.7 | 23 |
| M · 100 queues, 1% matched | 25.00 | 12.064 | 12.440, 12.064, 11.704 | 113.2 | 43 |

The limits were a 5% regression for B1 throughput and p99 against B0 and a 10% p99 regression for M against B1. All passed. Throughput changed by less than 0.01%. The observed p99 fell by 3.61% and 22.13% respectively. The fixed admission rate and different mix of wake-ups limit what can be inferred. These observations establish no maximum throughput or guaranteed speedup.

## Filtering, duplicates and a slow journal

Each row describes a 300-second window. CPU is aggregate CPU time in seconds across the Rust workers, Python executors and PostgreSQL respectively. Worker memory is the sum of proportional set sizes at the end of the window.

| Scenario | Messages | Unique signals | Rust / Python / PostgreSQL CPU, s | Worker PSS, MiB | WAL, MiB | Commit p99, ms |
| --- | ---: | ---: | --- | ---: | ---: | ---: |
| I3 · 100 idle queues | 0 | 0 | 1.61 / 0.00 / 7.64 | 110.9 | 2.7 | — |
| F · Filter all | 300,000 | 0 | 23.74 / 0.00 / 5.21 | 111.0 | 2.7 | — |
| M · Mixed with workflows | 300,000 | 3,000 | 17.87 / 4.75 / 33.45 | 113.2 | 82.4 | 10.240 |
| D · 10% duplicate keys | 30,000 | 27,000 | 8.79 / 0.00 / 59.76 | 111.6 | 51.3 | 9.216 |
| P · Lock and larger bodies | 30,000 | 30,000 | 11.24 / 0.00 / 56.28 | 112.3 | 55.4 | 10.240 |

At 100 idle assignments the cluster submitted 300 renewal queries and updated 6,000 rows. Filtering 300,000 messages generated zero dispatch calls. The filtered ACK p99 was 0.240 ms. ACK timing ends at the local socket write. Commit timing covers matched deliveries only. The CSV records histogram bucket upper bounds in microseconds.

The pressure test increased bodies from 1 to 16 to 64 KiB and held a journal lock for 800 ms. The 500 ms lock timeout caused 12, 8 and 8 redeliveries. Reconciliation found exactly 30,000 distinct signals each time.

## Plan spare capacity

Rotating 20 credential versions reopened 20 channels. A broker outage left the other 50 queues running. Losing the busiest worker redistributed its readers in 29.13, 29.52 and 29.55 seconds. We allowed up to 32 assignments per worker for this test. With a limit of 20, four remaining workers can serve only 80 queues.

## Reproduce the measurements

Run `make verify-ms4` from the source checkout. The ARM64 Docker host ran PostgreSQL 15.20, two RabbitMQ 4.2.9 brokers and five workers running Python 3.15.3. The load generator used Python 3.14.11. Each worker had one CPU, 640 MiB of memory, one executor slot and a prefetch of one per channel. PostgreSQL had three CPUs and 2 GiB. Each broker had one CPU and 1 GiB. Workflow log storage was disabled.

The 100 queues were spread across two brokers. Each run started with a fresh journal and a 60-second warmup. The control client submitted one workflow per transaction. Across all timed windows it completed 90,000 workflows. The full command also checks recovery and wheel installation. Allow over four hours for the measurements.
