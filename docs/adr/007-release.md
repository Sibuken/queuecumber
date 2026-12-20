# 007 · Deployment and measurement

Use two Compose projects on one host or two Kubernetes Jobs. A Job completes after drain. A Deployment with an unchanged replica target could immediately replace a drained process. Revisit this choice if a controller can remove specific DRAINED workers. To return to warm operation, start a new group, verify readiness and switch admission.

A separate business database uses a local transaction and a repeatable workflow start with a receipt. The delivery window is shorter than request key retention. Before disabling the relay stop new requests and reconcile every unconfirmed row. Distributed transactions would add coordinator recovery.

## Measurements

Schedule arrivals on a monotonic clock independently of SDK replies. Record the SDK call on the host, first history commit via PostgreSQL track_commit_timestamp, attempt start via began_at and Python entry via the executor's Started marker just before invoking user code. Count missing markers separately. Estimate clock offset with the shortest of ten database round trips. Half that time estimates uncertainty at calibration. Long runs may also see drift.

Store raw timestamps, nearest-rank percentiles, lag, throughput, WAL per run and lost leases. PostgreSQL statistics lag makes empty claim counts approximate. Store Docker memory and the sum of process RSS from docker top separately. Shared pages can be counted more than once. BusyBox ps rounds large values to MiB or GiB. Identify environments by image ID, host and container Python versions and PostgreSQL version.

Double the rate until residual queue depth exceeds the threshold or throughput falls below 94% of the requested rate during a trial. This estimates sustainable rate only to the granularity of one step. Also test a one-minute burst. The six-hour soak runs at 70% of the measured I/O rate, with a build switch and worker loss.

Measure the warm path after 60 seconds of warmup with available slots, 1 KiB inputs, one zone and at least 10,000 starts. Targets include SDK to Python p95 up to 50 ms and p99 up to 150 ms, dashboard visibility p95 up to two seconds and safe recovery within 40 seconds over 20 trials with a 30-second lease and five-second renewals. Revisit targets only after reproducing deviations across at least three independent series with identical resources and versions. Inspect queueing, database time, Python dispatch, actual generator rate and background activity. Unexplained loss or duplicate accepted outcomes always block acceptance.

## Compose cold starts

`make bench-cold` runs five cycles of four wakeups each. Remove the container between probes and keep its image cached. The observer polls once per second. No container runs without demand. The async_io minimum is zero. The lease-loss probe runs a safe activity that waits on its first attempt only.

The cold.jsonl file records run and attempt IDs, cause, pool, Unix timestamps and two durations in microseconds. Exclude time before eligibility. Start at due_at for timers, the later of due_at and retry_at for retries, next_at for schedules and the earlier of lease_until and attempt_deadline for lost attempts.

1. Measure detection up to PostgreSQL's timestamp in the first positive observer reply.
2. Measure startup from detection to Docker StartedAt, including service checks and Compose invocation.
3. Measure startup to claim up to began_at of the first matching attempt after wakeup. Rust separately measures database connection including retries and pool startup through Ready including lifespan with monotonic clocks. Both are already part of this interval.
4. Measure claim to Python entry using Started from log_buffers by attempt_id. Wait up to five seconds outside the measured interval for asynchronous logs. Fail on missing or ambiguous markers.

PostgreSQL, Docker and Python share one VM clock. Correct for offset on separate hosts. Compute nearest-rank percentiles per cause. With five samples p95 and p99 both equal the maximum. These probes show variation but provide little evidence about rare delays. The single functional cycle in `make test-adapters` checks cross-database delivery separately and produces an incomplete performance report.

## Worker loss

Use the event timestamp in faults.jsonl recorded after the stop command completes. Compare the nearest 20 one-minute samples on each side, rounding offsets to whole minutes. Report offset zero separately to show the initial reaction. Flag incomplete windows. Require two stable container IDs before the event and one of those IDs afterward. Reject substitutions, duplicates and inconsistencies with the stopped worker ID.

Show CPU and Docker memory for the group and the surviving container. Calculate differences before rounding. Report total RSS only with complete samples. Count connections across the test PostgreSQL server and READY commands at each sample. An empty queue at sample time cannot exclude short waits. Validate completed runs independently against the journal.
