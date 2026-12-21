# Diagnose PostgreSQL scheduling cost

Start with `make bench-postgres` when changing the scheduler. It creates a private PostgreSQL 15 lab, installs the current journal and uses 35,000 closed runs and 5,000 queued workflows with 1,022-character inputs. No worker processes are needed. The queue stays fixed while the lab compares the former command lookup in `apply('delay')` with the installed `ready_at` function. To reconstruct the previous plan it removes the new index in a private savepoint and rolls back before testing the production lookup.

The worker now asks each pool until the first miss in a scheduling pass. The journal finds the earliest eligible command per distinct free pool using `ready_wakeup`, a partial index on queue, pool and the later of due and retry time. Ordinary runs skip the PL/pgSQL eligibility function when there is no resource lock or applicable quota. After locking the chosen row the journal still enforces admission with `blocked()`.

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

## Verify a change

- Run `make bench-postgres` and compare rows visited, buffer accesses and calls for the same cases. Reject any change in the selected timestamp or claim. Check the indexed plan for an ordered scan with an early limit.
- Run `make verify-004` for weighted dispatch, competing workers, fair keys, quotas, resource locks and retries. Preserve the final locked admission check. A deadline estimate cannot authorize dispatch.
- Run `make bench-postgres-burst` for two fixed one-minute inputs on a fresh journal. It runs four workers at 64 and 128 submissions/s, includes drain time, samples PostgreSQL and worker CPU in `scheduler-load.jsonl`, and verifies the workload and timer outcomes in `reconciliation.txt`. A fresh lab has less retained history than the historical scaling run.
- Run `make bench-smoke` to check the worker path and `make bench` to compare steady and burst profiles. Inspect `profiles.jsonl`, `samples.jsonl` and `pg-series.jsonl`. The latter contains counters at the start and after draining each profile. The soak also snapshots PostgreSQL with the minute resource samples. Database statistics can lag. Report resets or incomplete captures separately.
- Keep the original run and a new trial in separate directories. Compare equal arrival rates, payloads, backlog, worker topology and retained history. Check submission latency, WAL per run and throughput as well as read cost. Use `make verify-007` for release acceptance.

The historical capture used `container-cpu.jsonl`, manual `postgres-early.csv` snapshots and 10-second `postgres.jsonl` samples starting late in the eight-worker burst. Full per-series PostgreSQL counters are available only in later runs. Keep raw logs, database exports and application inputs private.
