# Diagnose PostgreSQL scheduling cost

Start with `make bench-postgres` when changing the scheduler. It creates a private PostgreSQL 15 lab, installs the current journal and uses 35,000 closed runs and 5,000 queued workflows with 1,022-character inputs. No worker processes are needed. The queue stays fixed while the lab compares the former command lookup with `ready_at`, the minimum across the `pool_deadlines` results used by the worker. To reconstruct the previous plan it removes the new index in a private savepoint and rolls back before testing the production lookup.

On subscription, slot release or notification, `runtime('scan')` registers or refreshes the session and checks deadlines for free pools in one transaction. It returns admission, the pools due now and the next future deadline. The worker claims until each pool fills or misses. A miss triggers a short recheck because a competing claim or rate limit can change that deadline. A one-second fallback handles lost notifications. Unchanged heartbeats can skip session writes while more than 15 seconds of the 20-second lifetime remain.

Ordinary submissions notify at most one candidate session. All workers still receive deployment changes and resource or quota releases. The coordinator alone listens for schedule, child and timer changes. It also recovers expired leases. Check `pg_locks` for one granted advisory lock with `classid=0`, `objid=17439002` and `objsubid=1` in the journal database. Expect a single `qc-metrics` connection and one `qc-coordinator` connection per supervisor. See the [coordination decision](../adr/004-scheduling.md) for takeover and rollback.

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

## Verify a change

- Run `make bench-postgres` and compare rows visited, buffer accesses and calls for the same cases. Reject any change in the selected timestamp or claim. Check the indexed plan for an ordered scan with an early limit.
- Run `make verify-004` for weighted dispatch, competing workers, fair keys, quotas, resource locks and retries. Preserve the final locked admission check. A deadline estimate cannot authorize dispatch.
- Run `make bench-postgres-burst` for two fixed one-minute inputs on a fresh journal. It runs four workers at 64 and 128 submissions/s, includes drain time, samples PostgreSQL and worker CPU in `scheduler-load.jsonl`, and verifies the workload and timer outcomes in `reconciliation.txt`. A fresh lab has less retained history than the historical scaling run.
- Run `make bench-postgres-scale` to repeat both rates with two, four and eight replicas in separate journals. For other counts, use `PYTHONPATH=python:. .venv/bin/python -m bench.postgres_burst --workers 2 6`. Compare `schedule_tick` calls, commits, history scans, empty claims and end-to-end p99 at equal rates.
- Run `make bench-smoke` to check the worker path and `make bench` to compare steady and burst profiles. Inspect `profiles.jsonl`, `samples.jsonl` and `pg-series.jsonl`. The latter contains counters at the start and after draining each profile. The soak also snapshots PostgreSQL with the minute resource samples. Database statistics can lag. Report resets or incomplete captures separately.
- Keep the original run and a new trial in separate directories. Compare equal arrival rates, payloads, backlog, worker topology and retained history. Check submission latency, WAL per run and throughput as well as read cost. Use `make verify-007` for release acceptance.

The historical capture used `container-cpu.jsonl`, manual `postgres-early.csv` snapshots and 10-second `postgres.jsonl` samples starting late in the eight-worker burst. Full per-series PostgreSQL counters are available only in later runs. Keep raw logs, database exports and application inputs private.
