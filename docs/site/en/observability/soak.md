# What happens when a worker disappears?

In a six-hour PostgreSQL test, all **120,961** workload runs finished successfully. The remaining worker kept up immediately after its peer stopped. Later, the queue grew to 139 ready commands in one sample. The median completion time of 276 ms hides a p99 of almost 16 seconds.

This is a historical measurement from 20 December 2026 on local snapshot `7c700a1b7573`, before the Rust executor protocol changes. Use it to interpret the measurements and plan a test on your own hardware. Concurrent builds and other tests shared the Docker host.

## Workload

A Python client submitted 5.6 runs per second, 70% of the rate sustained in a short single-worker trial. Each workflow called one activity that waited 100 ms to simulate I/O. Separate timer probes ran every five seconds. The client ran on the host. Docker had 10 logical CPUs and 11.7 GiB of RAM. The lab used Python 3.14.11 and PostgreSQL 15.20.

- The test started with one worker. At minute 90, it activated a new build with two workers.
- At minute 180, the lab stopped one of them. The other stayed online for three more hours.
- The journal contained 125,642 distinct runs including 360 calibration runs and 4,321 timer probes. Each had one start and one successful outcome. No runs were left open.

## Where the time went

| Interval, ms | p50 | p95 | p99 |
| --- | ---: | ---: | ---: |
| Start commit to first claim | 21.24 | 2,118.48 | 7,901.50 |
| First claim to first Python log | 1.92 | 5.07 | 27.08 |
| SDK call to workflow close | 276.03 | 4,410.30 | 15,952.06 |
| Timer due to firing commit | 11.39 | 41.17 | 75.72 |

Percentiles describe separate distributions. Adding the first two rows does not give the completion latency. Closing a workflow also requires executing the activity and processing its result. The SDK and database clocks drifted during the test, so the apparent negative median time to the first commit is unsuitable for estimating database latency.

In the first 20 minutes after the worker stopped, p99 completion time was 444 ms. Of the 3,173 runs that took at least 10 seconds, 2,760 started between minutes 210 and 300. One lease expired at minute 289. The final 30 minutes had a p99 of 327 ms. The measurements cannot isolate the cause of the slowdown.

## Cost of losing a worker

These averages use 20 one-minute samples on each side, excluding the first sample after shutdown. The snapshots can miss short spikes.

| Metric | Before | After |
| --- | ---: | ---: |
| Surviving worker CPU, % | 30.29 | 55.16 |
| Surviving worker Docker memory, MiB | 240.31 | 240.06 |
| Total worker RSS, MiB | 557.80 | 278.71 |
| PostgreSQL connections | 26.15 | 20.25 |
| Ready commands | 1.95 | 0.55 |

The lab generated about 91,563 bytes of WAL per workload run, including background work. Measure queue age and completion latency alongside [worker metrics](metrics.md) before choosing how much spare capacity to keep.

## Run the experiment

From a development checkout with Docker Compose and the project dependencies installed, run `make soak`. Allow six hours plus calibration and cleanup. Use the directory printed by the command to rebuild the report locally.

```sh
.venv/bin/python -m bench.report reports/qcYOUR_RUN > reports/soak.md
```

A single lab reports other experiments as missing. For the full set, run `make verify-007` and inspect `summary.md` in the printed directory. Keep the raw journal and log files private.
