# Diagnose PostgreSQL scheduling cost

Start with `make bench-postgres` when changing the scheduler. It creates a private PostgreSQL 15 lab, installs the current journal and uses 35,000 closed runs and 5,000 queued workflows with 1,022-character inputs. No worker processes are needed. The queue stays fixed while the lab compares the former command lookup with `ready_at`, the minimum across the `pool_deadlines` results used by the worker. To reconstruct the previous plan it removes the new index in a private savepoint and rolls back before testing the production lookup.

On subscription, slot release or notification, `runtime('scan')` registers or refreshes the session and checks deadlines for free pools in one transaction. It returns admission, the pools due now and the next future deadline. The worker claims until each pool fills or misses. A miss triggers a short recheck because a competing claim or rate limit can change that deadline. A one-second fallback handles lost notifications. Unchanged heartbeats can skip session writes while more than 15 seconds of the 20-second lifetime remain.

Ordinary submissions notify at most one candidate session. All workers still receive deployment changes and resource or quota releases. The coordinator alone listens for schedule, child and timer changes. It also recovers expired leases. Check `pg_locks` for one granted advisory lock with `classid=0`, `objid=17439002` and `objsubid=1` in the journal database. Expect one `qc-metrics` and one `qc-cleanup` connection per journal, plus one `qc-coordinator` connection per supervisor. See the [coordination decision](../adr/004-scheduling.md) for takeover and rollback.

The journal finds the earliest eligible command per distinct free pool using `ready_wakeup`, a partial index on queue, pool and the later of due and retry time. Ordinary runs skip the PL/pgSQL eligibility function when there is no resource lock or applicable quota. After locking the chosen row the journal still enforces admission with `blocked()`.

The benchmark checks the timestamp against an independent expectation and verifies actual `delay` and `claim` calls. The test covers a matching pool, unrelated pools, duplicate free slots and no slots. In the constrained case the first command is on another queue, the second waits for a lock, the third waits for quota and the fourth has a future retry time. The fifth must win.

Inspect `scheduler.json` in the printed directory. Each case includes seven warm execution times, their median, calls to `blocked()`, shared block accesses and a JSON plan from `EXPLAIN (ANALYZE, BUFFERS, TIMING OFF)`. Compare like-for-like cases. Planning, network, contention, index maintenance and the other deadlines in `delay` are outside the timed lookup. On the same PostgreSQL 15.20 database limited to one CPU, the median matching lookup fell from 189.313 ms to 0.017 ms. Shared block accesses fell from 7,746 to 7, and eligibility checks from 40,000 to zero. With the constrained queue, the indexed lookup took 0.059 ms and made two checks. For an empty list of free pools, the old and new queries took 0.007 and 0.009 ms. These are isolated query measurements.

The index and functions are part of the unreleased initial Refinery migration. An existing experimental database with the previous checksum needs a fresh test journal. Never edit a stored checksum to bypass the migration check.

## Why this case matters

A 21 December 2026 run on local snapshot `7c700a1b7573` used PostgreSQL 15.20 and Python 3.14.11 on a shared ARM64 Docker host with 10 logical CPUs and 11.7 GiB of RAM. Each empty workflow returned its input. The client submitted work for 60 seconds. Throughput includes draining. Each worker had one workflow slot, two asynchronous I/O slots, one blocking I/O slot and one isolated slot.

| Workers | Offered/s | Runs | Completed/s | Ready at end of input | Drain, s | p99 completion, s | Approx. empty claims |
| ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| 4 | 64 | 3,840 | 63.84 | 1 | 0.15 | 0.208 | 55,071 |
| 8 | 64 | 3,840 | 63.83 | 3 | 0.16 | 0.196 | 88,305 |
| 4 | 128 | 7,680 | 18.46 | 5,898 | 356.06 | 355.451 | 91,674 |
| 8 | 128 | 7,680 | 12.29 | 6,418 | 564.81 | 564.359 | 222,159 |

At 128 submissions/s the mean sampled CPU load for PostgreSQL rose from 3.86 cores with four workers to 7.53 with eight. The workers together averaged 0.66 and 0.73 cores respectively. The samples span first submission through last close, with 13 and 20 readings roughly 32 seconds apart. The largest PostgreSQL reading was 8.64 cores. Do not add the VM process to container CPU figures. It includes the same work. Each stage retained the previous history, so worker count and journal size both changed.

| Workers | UTC window | Ready workflows | Finish calls | Calls to blocked | Rows read by sequential scans of runs |
| ---: | --- | ---: | ---: | ---: | ---: |
| 4 | 08:09:02–08:09:27 | 5,031 → 4,828 | 204 | 14,744,049 | 17,733,897 |
| 8 | 08:24:58–08:25:44 | 3,659 → 3,383 | 276 | 27,464,998 | 45,979,254 |

These are differences of database-wide counters during two drain intervals. A finish call counts an attempt and may include a timer probe. No open run in those snapshots had a resource key or quota. The function name `blocked` counts checks, not observed lock waits. No active backend in those snapshots reported a blocking PID.

A representative plan for the command deadline scanned `runs`, filtered on `blocked(y.*)`, looked up live commands and then tested the pool. Even a free pool with no matching work could scan retained runs. A separate claim plan sorted eligible candidates before the 32-row limit. The counters include both paths. Recheck the plan on the target build and data distribution before attributing the entire cost to either path.

## Four-worker repeat with the indexed lookup

On 21 December 2026, `make bench-postgres-burst` submitted two one-minute series on a fresh PostgreSQL 15.20 journal. The 128/s series retained the first series. All 11,520 workflows and 24 timer probes matched the final database export. There were no expired attempts or missing workload logs. The values below come from the unreleased native journal.

| Offered/s | Completed/s | Ready at end of input | Drain, s | p50, ms | p99, ms | PostgreSQL CPU, cores | Workers CPU, cores | WAL bytes/run |
| ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| 64 | 63.84 | 1 | 0.147 | 7.58 | 89.50 | 0.51 | 0.25 | 28,899 |
| 128 | 127.67 | 1 | 0.155 | 6.27 | 2,302.05 | 0.99 | 0.36 | 25,194 |

CPU is the unweighted mean of six container samples per series, using 100% as one core. Worker values sum four containers. At 128/s a sample saw 193 ready workflows, even though just one remained at the end of input. Check tail latency when sizing a deployment. The older run had more retained history, a different binary and a different sampling interval. Use the fixed-data query comparison above to isolate the lookup change.

The approximate number of empty claims increased to 123,525 and 133,923 respectively. At 64/s the WAL volume per run increased from 24,562 to 28,899 bytes. Measure empty polling and WAL flush latency before increasing the worker count. PostgreSQL statistics can lag the profile boundaries. Use the reconciled run export for completeness.

## Four-worker repeat with fewer claims and writes

The next trial used the same `make bench-postgres-burst` setup and input order on a fresh journal. It combined the free-pool check, coalesced heartbeat writes and selective wakeups. The baseline below is the indexed lookup from the preceding section. Each trial reconciled all 11,520 workflows and 24 timer probes. Neither trial reported expired attempts, missing workload logs or deadlocks.

| Offered/s | Scheduler | Approx. empty claims | PostgreSQL commits | WAL bytes/run | PostgreSQL CPU, cores | Workers CPU, cores |
| ---: | --- | ---: | ---: | ---: | ---: | ---: |
| 64 | Indexed | 123,525 | 235,915 | 28,899 | 0.51 | 0.25 |
| 64 | Filtered | 11,452 | 97,889 | 19,966 | 0.45 | 0.25 |
| 128 | Indexed | 133,923 | 277,149 | 25,194 | 0.99 | 0.36 |
| 128 | Filtered | 22,563 | 191,750 | 19,993 | 0.65 | 0.27 |

Empty claims are the change in `claim` calls minus the number of new attempts. Workers can race for the same command after a wakeup. The locked claim still decides who runs it. PostgreSQL commits and WAL include all activity during each profile, including timer probes. CPU uses the same six-sample average per series as above.

| Offered/s | Scheduler | Completed/s | Drain, s | p50, ms | p95, ms | p99, ms |
| ---: | --- | ---: | ---: | ---: | ---: | ---: |
| 64 | Indexed | 63.84 | 0.147 | 7.58 | 27.96 | 89.50 |
| 64 | Filtered | 63.84 | 0.149 | 8.09 | 10.85 | 23.37 |
| 128 | Indexed | 127.67 | 0.155 | 6.27 | 1,857.32 | 2,302.05 |
| 128 | Filtered | 127.67 | 0.155 | 5.68 | 7.39 | 19.72 |

Latency spans SDK submission through workflow close (`ms.end_to_end` in `profiles.jsonl`). Each series had one ready workflow when input stopped and zero open workflows after draining. At 64/s median latency rose by 0.51 ms. At 128/s the large tail seen in the baseline did not recur. These are single one-minute observations on a shared host. Repeat them before drawing conclusions about tail latency or maximum throughput.

## Horizontal scaling with one coordinator

On 21 December 2026, `make bench-postgres-scale` ran each replica count in a separate PostgreSQL 15.20 journal on the same shared ARM64 Docker host. Workers used the same five slots as above. Each journal received 3,840 empty workflows over one minute followed by 7,680 over the next minute, plus 24 timer probes. All 34,560 workflows and 72 probes matched the final exports. The profiles reported no missing logs, errors, expired attempts, open runs or deadlocks.

| Workers | Offered/s | Completed/s | PostgreSQL CPU, cores | Worker CPU, cores | End-to-end p99, ms | Commits | Claims | Schedule checks | History scans | WAL bytes/run |
| ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| 2 | 64 | 63.84 | 0.288 | 0.174 | 19.52 | 31,628 | 3,865 | 240 | 30 | 19,509 |
| 2 | 128 | 127.67 | 0.280 | 0.130 | 85.58 | 62,601 | 7,884 | 244 | 31 | 19,538 |
| 4 | 64 | 63.84 | 0.330 | 0.193 | 24.24 | 31,934 | 3,894 | 244 | 31 | 19,433 |
| 4 | 128 | 127.67 | 0.316 | 0.147 | 206.61 | 63,325 | 8,177 | 243 | 30 | 19,467 |
| 8 | 64 | 63.84 | 0.357 | 0.194 | 22.39 | 32,443 | 3,899 | 244 | 30 | 19,507 |
| 8 | 128 | 127.67 | 0.344 | 0.158 | 22.52 | 63,839 | 8,147 | 243 | 31 | 19,498 |

CPU is the unweighted mean of six samples per profile. Worker CPU sums the replicas. Commits include monitoring and timer traffic. Claims and schedule checks are deltas from `pg_stat_user_functions`. History scans count sequential scans of `history`. PostgreSQL statistics can cross profile boundaries. Compare total calls across trials. Subtracting the exact number of attempts can give a negative estimate of empty claims when these counters lag. The report flags that estimate as unavailable.

Each timer probe needs two workflow attempts, so the two profiles together produced 11,568 attempts per journal. The per-worker ranges below include both profiles. Check `distribution.jsonl` against `attempts.csv` before interpreting the aggregate rates.

| Workers | Fewest attempts | Most attempts |
| ---: | ---: | ---: |
| 2 | 5,728 | 5,840 |
| 4 | 2,813 | 2,949 |
| 8 | 1,391 | 1,484 |

At 128/s, 284 of the 316 four-worker submissions taking more than 50 ms started during seconds 31 through 33. The median time between the initial commit and claim for those 316 workflows was 110.51 ms. A separate fresh four-worker repeat completed at 127.67/s with p99 17.64 ms, 0.278 PostgreSQL cores, 62,951 commits, 7,907 claims, 244 schedule checks and 30 history scans. It reconciled another 11,520 workflows and 24 timer probes. The short trials cannot establish the cause of the spike.

A fixed input rate reveals changes in PostgreSQL overhead and latency. It cannot establish peak throughput. Measure your own handler durations and failure budget before sizing a deployment.

## Capacity under bounded demand

Use `make bench-capacity` to compare release workers on one queue without a fixed arrival rate. The tables in this section predate batch admission. The benchmark requires Linux containers with cgroup v2. Each replica count gets a fresh PostgreSQL instance and a 64-run empty workflow warmup followed by 32 activity warmups. For the rolling profiles, the driver submits eight starts per transaction, checks open runs every 2 ms when full and drains each window. It measures 1,024 empty workflows at each window size and 512 workflows with a 100 ms activity. The activity requires three attempts including the two workflow activations.

On 21 December 2026 the baseline used `49b3ee1`. The revised claim orders ready commands first, then checks routing and eligibility on demand. The 32-candidate limit applies after these checks. The same row locks and cursor rotation apply to admission. The journal's initial migration changed, so reproduce on a fresh journal.

| Replicas | Window | Earlier runs/s | Revised runs/s | Earlier candidate SQL, ms | Revised candidate SQL, ms | Revised CPU ms/run, PostgreSQL / Rust / Python |
| ---: | ---: | ---: | ---: | ---: | ---: | --- |
| 4 | 32 | 433.80 | 463.34 | 102.11 | 57.95 | 1.613 / 0.186 / 0.283 |
| 8 | 32 | 481.80 | 515.76 | 100.59 | 70.38 | 2.172 / 0.332 / 0.371 |
| 4 | 128 | 338.92 | 397.72 | 607.19 | 138.62 | 2.013 / 0.215 / 0.322 |
| 8 | 128 | 355.48 | 510.78 | 555.13 | 130.98 | 2.219 / 0.303 / 0.381 |

At eight replicas and a window of 128, shared buffer hits in the candidate query fell from 1,226,759 to 99,347. Median time from `eligible_at` to `started_at` fell from 336.44 to 231.35 ms. The median from `started_at` to `closed_at` changed from 1.78 to 1.52 ms. The cursor lookup returned no row 2,595 times in 3,619 calls before the change and 1,971 times in 2,995 calls after it. `SKIP LOCKED` allows another worker to try later. These counts measure misses, not time spent blocked. For a window of 64 workflows with an activity, throughput barely changed with the new query (74.51 to 74.17/s at four replicas and 146.48 to 146.15/s at eight).

Inspect `capacity.jsonl` for process CPU and attempt counts and `refills.jsonl` for outstanding work before each submission. Each profile JSON lists the query prefix, calls, rows, total execution milliseconds and shared buffer hits from nested `pg_stat_statements` entries. Search for `from commands q where q.namespace` and `select * from turns`. Timings overlap between functions and their callees. PostgreSQL CPU includes submission and polling. Process CPU comes from Linux tick counters, so small deltas are approximate. These single short profiles include instrumentation overhead. Use repeated trials and sustained application traffic for sizing.

## Compare single and batched admission

Use `make bench-capacity BENCH_ARGS="--workflow-slots 2"` to allow two simultaneous workflows per replica. Keep the two async slots unchanged. The additional `preloaded-256` profile submits eight groups of 256 empty workflows. Each group becomes visible in one commit after the preceding group has drained. Check `refills.jsonl` for eight zeros. The lab records each group’s duration from the initial history transaction commit through the final run commit using `pg_xact_commit_timestamp`. Divide 2,048 by the sum of those durations for `drain_runs_s`. The ordinary `runs_s` and CPU costs include submission and polling.

For each profile, `peak_slots_per_worker` gives the largest overlap of attempt intervals on any one worker per pool. The benchmark fails if the recorded overlap exceeds the configured slots. Measure admission calls including misses with the nested `select * from worker_sessions where id=` query ending in `for share`. One such check covers the entire group of offers. Count `select * from turns` calls separately. The insertion trigger also reads the table to initialize routing state.

Before coalescing management hints, two workflow slots per worker gave the following results on the same ARM64 host for eight committed groups of 256. CPU is per workflow over the full submission and drain interval. The rate in the last column excludes submission. The last two trials ran in reverse replica order.

| Admission | Replicas | Claim calls | Locked cursor lookups | CPU ms/run, PostgreSQL / Rust / Python | Drain runs/s |
| --- | ---: | ---: | ---: | --- | ---: |
| Single with shared cursor | 4 | 3,801 | 3,801 | 1.725 / 0.195 / 0.356 | 539.37 |
| Single with shared cursor | 8 | 5,893 | 5,893 | 2.187 / 0.293 / 0.400 | 545.24 |
| Independent, up to two | 4 | 2,021 | 0 | 1.951 / 0.220 / 0.498 | 817.10 |
| Independent, up to two | 8 | 1,991 | 0 | 2.219 / 0.269 / 0.601 | 866.48 |
| Repeat | 8 | 1,995 | 0 | 2.115 / 0.264 / 0.542 | 977.38 |
| Repeat | 4 | 2,024 | 0 | 1.875 / 0.205 / 0.488 | 1,006.40 |

At eight replicas, 3,838 of the 5,893 original cursor lookups missed. The new worker still made close to one claim per completion when draining a backlog. Most slots became free individually. In the rolling 128-run profile it took 762 and 797 claim calls for 1,024 completed workflows. Neither profile isolates the contribution of batching from the change to admission.

To investigate remaining contention, inspect the run row lock in `finish` and the foreign key check on `attempts`. At eight replicas these two statements accumulated 541 and 448 ms in the first trial and 432 and 225 ms in the repeat. At four replicas the corresponding numbers were 380 and 6 ms, then 414 and 5 ms. PostgreSQL execution time includes waits. Collect lock wait samples and blocker IDs before attributing these costs to a specific writer.

## Separate management notifications from worker wakeups

A separate diagnostic used eight replicas with two workflow slots each, `log_lock_waits=on` and `deadlock_timeout=1ms` on a private journal. It sampled `pg_blocking_pids` alongside the eight preloaded groups. Keep these settings confined to disposable diagnostics. Logging and sampling affect timings and logs may contain sensitive SQL.

With the original management trigger, PostgreSQL logged 2,105 waits over the threshold for an exclusive object lock (class 1262, object 0). In a control that omitted only `pg_notify('qc_changes','')`, the count fell to zero. Drain throughput in these two diagnostic runs was 850.30 and 1,343.01/s. Worker notifications, history writes and outbox handling stayed enabled. Do not deploy the control.

The current trigger retains `qc_changes`. One overlapping transaction can send a management hint using a nonblocking advisory lock. Other transactions continue recording history and preparing webhook deliveries. If an update misses the hint, the API's one-second SSE refresh checks the latest revision. Confirm this with `make verify-005`, `make verify-006` and `make test-observers`. With coalescing enabled, the same eight-replica diagnostic logged one wait over the threshold (1.144 ms) and drained 1,727.06 runs/s. Use the unsampled trials below for throughput comparisons.

The final build repeated the same two-slot benchmark, including a reverse-order repeat. These are unmodified application runs without lock sampling. The last column still measures only the drain.

| Replicas | Claim calls | Locked cursor lookups | CPU ms/run, PostgreSQL / Rust / Python | Drain runs/s |
| ---: | ---: | ---: | --- | ---: |
| 4 | 2,025 | 0 | 1.976 / 0.244 / 0.566 | 1,318.13 |
| 8 | 2,008 | 0 | 2.276 / 0.337 / 0.645 | 1,560.31 |
| 8 | 2,021 | 0 | 2.273 / 0.317 / 0.649 | 1,601.14 |
| 4 | 2,024 | 0 | 1.783 / 0.225 / 0.513 | 1,482.37 |

Across both repeats, draining reached 1,395.44/s at four replicas and 1,580.46/s at eight. The earlier unbatched eight-replica run reached 545.24/s. CPU per run increased even though the backlog drained faster. With a 100 ms activity and 64 outstanding runs, throughput including submission rose from 74.68/s at four replicas to 147.59/s at eight. Measure both profiles and the application workload separately.

## Verify a change

- Run `make bench-postgres` and compare rows visited, buffer accesses and calls for the same cases. Reject any change in the selected timestamp or claim. Check the indexed plan for an ordered scan with an early limit.
- Run `make verify-004` for weighted dispatch, competing workers, fair keys, quotas, resource locks and retries. Preserve the final locked admission check. A deadline estimate cannot authorize dispatch.
- Run `make bench-postgres-burst` for two fixed one-minute inputs on a fresh journal. It runs four workers at 64 and 128 submissions/s, includes drain time, samples PostgreSQL and worker CPU in `scheduler-load.jsonl`, and verifies the workload and timer outcomes in `reconciliation.txt`. A fresh lab has less retained history than the historical scaling run.
- Run `make bench-postgres-scale` to repeat both rates with two, four and eight replicas in separate journals. For other counts, use `PYTHONPATH=python:. .venv/bin/python -m bench.postgres_burst --workers 2 6`. Compare `schedule_tick` calls, commits, history scans, empty claims and end-to-end p99 at equal rates.
- Run `make bench-smoke` to check the worker path and `make bench` to compare steady and burst profiles. Inspect `profiles.jsonl`, `samples.jsonl` and `pg-series.jsonl`. The latter contains counters at the start and after draining each profile. The soak also snapshots PostgreSQL with the minute resource samples. Database statistics can lag. Report resets or incomplete captures separately.
- Keep the original run and a new trial in separate directories. Compare equal arrival rates, payloads, backlog, worker topology and retained history. Check submission latency, WAL per run and throughput as well as read cost. Use `make verify-007` for release acceptance.

The historical capture used `container-cpu.jsonl`, manual `postgres-early.csv` snapshots and 10-second `postgres.jsonl` samples starting late in the eight-worker burst. Full per-series PostgreSQL counters are available only in later runs. Keep raw logs, database exports and application inputs private.
