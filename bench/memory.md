# Worker memory and throughput

Use this comparison to decide whether to share a Python process. The older
`bench.memory_load` scenarios vary the load and topology. Use
`bench.memory_compare` for a controlled comparison across two builds.

## Reproduce the comparison

Run from the repository root with Docker, cgroup v2, Linux containers and the
project development environment. The driver can run on Docker Desktop. It reads
`/proc` inside the worker container. Choose a new output file for each run.

```bash
mkdir -p reports
baseline=$(mktemp -d reports/memory-baseline.XXXXXX)
git archive f25b397bb48712dcb7cf2843d08207f9b621dffd | tar -x -C "$baseline"
cp examples/lab/memload.py "$baseline/examples/lab/"
docker build --target runtime -t qc:memory-master "$baseline"
docker build --target runtime -t qc:memory-pr .
docker build -f bench/Dockerfile.upb -t qc:memory-upb .
.venv/bin/python -m bench.memory_compare \
    --baseline qc:memory-master --candidate qc:memory-pr \
    --control qc:memory-upb --rounds 4 --output reports/memory.jsonl
```

The baseline includes the same benchmark application. The control image takes
the candidate and copies the baseline's official Protobuf runtime and generated
module. The build verifies the upb implementation. Check the Python minor
version and schema before changing either reference.

| Label | Worker | IPC codec | Workflow and async slots | Blocking processes |
|---|---|---|---|---:|
| master | f25b397 | upb | 4 × 1 and 2 × 4 | 8 |
| dedicated | bc5774f | SDK | 4 × 1 and 2 × 4 | 8 |
| shared | bc5774f | SDK | 1 × (4 + 8) | 8 |
| upb | bc5774f | upb | 1 × (4 + 8) | 8 |

Each trial creates a fresh PostgreSQL 15 database and one release worker.
Each container gets 4 CPUs and 3 GiB. Every executor imports psycopg, SQLAlchemy
and the application settings. All layouts have 20 slots. The layout order rotates
once per round so each layout occupies each position once in four rounds.

Each case warms up with 16 workflows. The measured window holds up to 64
workflows, submitted in groups of 16. The mixed workflow waits 10 ms in each
of two sequential activities, one async and one blocking. The large case uses
the same workflow with a 16 KiB string. The CPU case runs a pure Python packing
calculation in a blocking activity. The empty case immediately returns its input.

| Case | Workflows per trial | Expected attempts per workflow |
|---|---:|---:|
| Mixed | 1,024 | 5 |
| Empty | 1,536 | 1 |
| CPU | 512 | 3 |
| Large | 512 | 5 |

The driver requires every workflow to succeed. It checks the total number of
attempts and requires all of them to reach DONE. It rejects process changes and
insufficient sampling. Each JSON line records a case, layout, round and samples.
Only compare runs from the same host and workload. Resource limits do not
reserve cores or eliminate background activity.

## Measurements

Throughput covers the first submission through the last observed completion.
Latency measures eligibility to closure in PostgreSQL. Worker CPU sums user and
system time for the Rust supervisor and all Python executors. The separate
probe process is excluded. PostgreSQL CPU comes from its container cgroup.
Both CPU costs are milliseconds per completed workflow. PSS apportions shared
pages among processes. The reported peak is the highest sampled sum of worker
PSS, with samples at the boundaries and about every 150 ms. Brief spikes between
samples can be missed. The table shows medians of four trials, including the
median of the four individual p95 values.

Measured on ARM64 Linux with CPython 3.15 and PostgreSQL 15. See the [64 individual measurements](memory-results.csv).

| Case | Layout | Workflows/s | p95 ms | Peak PSS MiB | Worker CPU ms | PG CPU ms |
|---|---|---:|---:|---:|---:|---:|
| mixed | master | 149.05 | 457.49 | 798.53 | 3.34 | 10.08 |
| mixed | dedicated | 146.25 | 484.81 | 666.72 | 4.21 | 10.83 |
| mixed | shared | 148.09 | 458.61 | 435.88 | 2.73 | 9.28 |
| mixed | upb | 133.45 | 562.19 | 453.06 | 3.30 | 11.33 |
| empty | master | 682.73 | 133.44 | 798.53 | 0.42 | 1.94 |
| empty | dedicated | 699.10 | 134.91 | 666.74 | 0.51 | 1.91 |
| empty | shared | 708.08 | 114.38 | 436.13 | 0.31 | 1.73 |
| empty | upb | 667.13 | 144.10 | 453.32 | 0.29 | 1.88 |
| cpu | master | 156.56 | 404.39 | 799.15 | 15.08 | 13.15 |
| cpu | dedicated | 165.45 | 368.31 | 668.83 | 14.53 | 12.48 |
| cpu | shared | 154.65 | 462.34 | 437.50 | 14.49 | 12.44 |
| cpu | upb | 160.68 | 391.69 | 454.55 | 13.97 | 11.81 |
| large | master | 96.82 | 667.06 | 801.82 | 6.32 | 26.26 |
| large | dedicated | 98.06 | 705.11 | 670.19 | 6.40 | 25.00 |
| large | shared | 99.76 | 641.82 | 438.95 | 4.66 | 22.22 |
| large | upb | 99.21 | 625.12 | 456.62 | 4.48 | 22.50 |

Across the 64 measurements, 57,344 workflows succeeded with 172,032 completed
attempts. The probe took 1,905 snapshots during measurement. Both allocator
flags were unset. A subsequent change requires an explicit trim flag even
when users set `PYTHONMALLOC=malloc`.

The shared layout saved 45.4% of peak PSS on mixed work. Relative to master,
median throughput changed by −0.6% and p95 by +0.2%. Worker CPU fell by 18.2%.
Individual mixed trials ranged from 113.5 to 172.3 workflows/s for shared and
147.5 to 156.0 for master. Four trials cannot establish equivalence.

The dedicated layout saved 16.5% on mixed work but used 26.0% more worker CPU
per workflow. On CPU work it improved throughput by 5.7% and reduced p95 by
8.9%. With a single shared event loop CPU p95 increased by 14.3% over master.
Keep dedicated processes if that tail matters.

The upb control adds about 17 MiB across the nine processes. The SDK codec
used 7.9% more worker CPU per empty workflow than upb. The ranking varied
by workload, as did PostgreSQL CPU. End-to-end results include scheduling,
database and application time. They cannot establish a universal codec speedup.

## Check the CPU latency trade-off

The follow-up uses two shared processes. Each gets two workflow slots and
four async slots. Eight independent blocking processes remain available.
Compare against a fresh baseline with the same warm-up and load sizes.

```bash
.venv/bin/python -m bench.memory_compare \
    --baseline qc:memory-master --candidate qc:memory-pr \
    --balanced --rounds 4 --output reports/memory-balanced.jsonl
```

The [32 paired measurements](memory-balanced.csv) cover 28,672 additional workflows.

| Case | Layout | Workflows/s | p95 ms | Peak PSS MiB | Worker CPU ms | PG CPU ms |
|---|---|---:|---:|---:|---:|---:|
| mixed | master | 146.07 | 493.37 | 798.38 | 3.75 | 10.92 |
| mixed | balanced | 143.11 | 506.32 | 482.42 | 4.22 | 11.93 |
| empty | master | 704.35 | 145.60 | 798.38 | 0.48 | 1.99 |
| empty | balanced | 730.93 | 124.66 | 482.63 | 0.44 | 1.89 |
| cpu | master | 146.72 | 384.94 | 799.08 | 18.44 | 16.40 |
| cpu | balanced | 159.71 | 395.97 | 484.35 | 15.26 | 13.31 |
| large | master | 100.52 | 642.83 | 801.57 | 5.96 | 25.22 |
| large | balanced | 94.13 | 660.13 | 485.74 | 6.70 | 29.09 |

Two shared processes saved about 39% of peak PSS across all four cases.
CPU throughput rose 8.9% and p95 was 2.9% higher. The 16 KiB case lost 6.4%
of throughput and used 12.5% more worker CPU per workflow. Mixed worker CPU
increased 12.6%. This layout did not consistently preserve performance.
Use the paired baseline in this table for these comparisons. Host load and
database costs varied between the two experiments.

For this application, use the single shared event loop for mixed I/O when
memory is scarce. Start with dedicated executors for CPU-sensitive work.
These fixed layouts predate the automatic policy below. Measure latency and
CPU costs before changing an application's layout.

## Automatic pool selection

The previous default and previous `auto` policy both come from `71c6cdf`.
The candidate runs with `QUEUECUMBER_POOLS` unset. The workload and Docker limits
match the earlier comparison. Here the number of slots is an output of the
planner. Each case runs three times with rotating layout order. The driver
checks the capacities advertised in PostgreSQL and the number of Python processes.
This catalog has no isolated pool. The CPU activity uses `blocking_io`.

| Layout | Configuration | Processes | Workflow | Async I/O | Blocking I/O |
|---|---|---:|---:|---:|---:|
| old-default | Unset, previous worker | 3 | 1 | 1 | 1 |
| old-auto | `auto`, previous worker | 7 | 1 | 8 | 2 |
| default | Unset, current worker | 4 | 2 | 8 | 4 |

```bash
mkdir -p reports
baseline=$(mktemp -d reports/auto-baseline.XXXXXX)
git archive 71c6cdf1a76ba9a8ad25c595612613607f13d6b3 | tar -x -C "$baseline"
docker build --target runtime -t qc:previous "$baseline"
docker build --target runtime -t qc:current .
.venv/bin/python -m bench.memory_compare --automatic \
    --baseline qc:previous --candidate qc:current \
    --rounds 3 --output reports/automatic.jsonl
```

The [36 measurements](memory-automatic.csv) cover 32,256 workflows and 96,768
completed attempts. Metrics are medians, with CPU in milliseconds per workflow.

| Case | Layout | Workflows/s | p95 ms | Peak PSS MiB | Worker CPU ms | PG CPU ms |
|---|---|---:|---:|---:|---:|---:|
| mixed | old-default | 61.56 | 1019.78 | 157.90 | 3.06 | 6.86 |
| mixed | old-auto | 68.75 | 1009.40 | 343.03 | 3.67 | 8.45 |
| mixed | default | 109.33 | 650.87 | 205.69 | 2.94 | 7.85 |
| empty | old-default | 305.09 | 207.99 | 157.88 | 0.35 | 1.30 |
| empty | old-auto | 359.21 | 198.69 | 343.02 | 0.35 | 1.35 |
| empty | default | 454.01 | 144.21 | 205.70 | 0.38 | 1.51 |
| cpu | old-default | 71.09 | 881.00 | 158.33 | 11.29 | 4.50 |
| cpu | old-auto | 120.83 | 560.55 | 343.39 | 11.88 | 5.86 |
| cpu | default | 164.61 | 371.06 | 206.49 | 11.66 | 7.32 |
| large | old-default | 53.54 | 1273.12 | 158.95 | 5.33 | 13.32 |
| large | old-auto | 54.62 | 1267.99 | 343.92 | 4.39 | 11.41 |
| large | default | 79.06 | 861.11 | 207.09 | 5.08 | 11.40 |

Relative to the previous automatic policy, mixed throughput increased 59.0%,
p95 fell 35.5% and worker PSS fell 40.0%. The previous unset policy was smaller.
It used about 48 MiB less worker memory while completing 61.56 workflows/s
versus 109.33 for the new default. The difference includes both process
placement and concurrency changes.

CPU cost varied. Compared with the previous automatic policy, PostgreSQL CPU
per CPU-bound workflow increased 24.9% and worker CPU per large workflow
increased 15.6%. Three local trials are useful for choosing a starting point.
Recheck the application, its database and any downstream connection limits
before increasing the number of replicas.

## Idle and renewed demand

In a separate trial on the same limits, the current worker began with four
Python processes and a combined worker PSS of 201 MiB. After 61 seconds idle,
two Python processes remained and worker PSS was 107 MiB. The journal showed
one available slot per pool. We submitted 160 workflows, each awaiting a
600 ms async activity, with a window of 16. A second shared process was visible
17 seconds after submission. The worker kept the same session and completed
all 160 workflows in 45 seconds with 480 completed attempts. The blocking
pool stayed at one process. This single trial checks the transition and
does not establish a wake-up deadline.

## Worker and PostgreSQL CPU at fixed capacity

Use `--paired` to compare builds that select the same automatic pools. Both
images must advertise two workflow slots, eight async slots and four blocking
slots across four Python processes. Each container has four CPUs and 3 GiB of
memory. The trial order alternates between rounds. Each trial uses a new
PostgreSQL 15 instance and the same application imports.

```bash
mkdir -p reports
baseline=$(mktemp -d reports/paired-baseline.XXXXXX)
git archive 9826c1d | tar -x -C "$baseline"
docker build --target runtime -t qc:baseline "$baseline"
docker build --target runtime -t qc:candidate .
.venv/bin/python -m bench.memory_compare --paired \
    --baseline qc:baseline --candidate qc:candidate \
    --rounds 4 --output reports/paired.jsonl
```

The driver checks every run for success, completed attempts and the expected
step IDs, including repeated workflow activations. It rejects process restarts
and gaps in memory sampling. It reports missed targets per case using unrounded
medians. Targets are at least 10% lower worker CPU, 5% lower PostgreSQL CPU
and 10% lower peak worker PSS, with no throughput loss or increase in p95 or p99.

The last case, `payload`, holds up to 32 workflows in flight. Each calls
one async activity with 512 KiB of repeated ASCII text and waits 350 ms.
It submits 64 workflows per trial in groups of eight. This case exposes
the memory cost of waiting for large inputs and results. The repeated text
compresses well in PostgreSQL.

The [40 measurements](memory-paired.csv) cover 29,184 workflows and 87,552
attempts, excluding warmup. The baseline uses `9826c1d`. The candidate caches
schema metadata, reduces copying during replay and IPC, decodes typed JSONB
responses directly and writes log snapshots in batches. The table shows
medians of four trials per case on Linux ARM64 with CPython 3.15. CPU columns
are milliseconds per completed workflow. Worker totals include Rust. Each
PSS column reports its own sampled peak in MiB.

| Case | Layout | Workflows/s | p95 ms | Peak PSS MiB | Worker CPU ms | PG CPU ms | p99 ms | Rust CPU ms | Rust PSS MiB |
|---|---|---:|---:|---:|---:|---:|---:|---:|---:|
| mixed | baseline | 106.52 | 644.27 | 205.79 | 3.37 | 8.39 | 668.24 | 0.87 | 8.11 |
| mixed | candidate | 109.47 | 642.09 | 205.71 | 2.60 | 7.47 | 666.59 | 0.71 | 8.00 |
| empty | baseline | 459.08 | 137.67 | 205.79 | 0.42 | 1.56 | 157.43 | 0.14 | 8.09 |
| empty | candidate | 471.17 | 132.86 | 205.70 | 0.40 | 1.48 | 143.77 | 0.12 | 7.99 |
| cpu | baseline | 155.53 | 397.36 | 206.80 | 11.99 | 8.31 | 442.79 | 0.56 | 8.11 |
| cpu | candidate | 164.40 | 371.42 | 206.54 | 11.57 | 7.40 | 403.45 | 0.49 | 7.99 |
| large | baseline | 81.30 | 804.40 | 207.51 | 4.45 | 14.66 | 819.15 | 1.36 | 8.77 |
| large | candidate | 81.94 | 790.03 | 207.28 | 3.69 | 12.49 | 806.14 | 1.21 | 8.69 |
| payload | baseline | 19.58 | 1487.89 | 247.58 | 19.30 | 47.37 | 1499.16 | 6.72 | 27.20 |
| payload | candidate | 20.00 | 1429.61 | 240.51 | 15.31 | 46.39 | 1437.59 | 6.02 | 21.00 |

Across the measured workflows, mean worker CPU fell from 3.83 to 3.37 ms
per workflow (12.2%) and PostgreSQL CPU from 7.01 to 6.38 ms (9.1%).
These means divide total CPU time by total completed workflows. They give
more weight to the cases with more runs. The per-case medians above show
where the savings occurred.

- Median throughput rose 0.8–5.7% and median p95 and p99 fell in all five
  cases. Individual rounds varied. For example, the candidate completed
  more CPU-bound workflows per second in two of four paired rounds.
- Worker CPU met the 10% reduction target for mixed, large and payload.
  PostgreSQL CPU met its 5% reduction target for mixed, CPU and large.
- No case met the 10% worker memory reduction target. Median idle PSS with the
  application loaded was 201.33 MiB on the baseline and 201.08 MiB on the
  candidate. For 512 KiB inputs, peak Rust PSS fell 22.8% but total peak
  worker PSS fell only 2.9%. With smaller inputs the change was below 0.2%.

Across all timed windows, log writes fell from 41,665 to 2,607 SQL statements.
The number of rows affected rose from 41,665 to 46,375. After the grace period
the baseline had logs for 40,286 of 43,776 attempts. The candidate had logs for
all 43,776 attempts, with 87,552 entries.

### How to read the log counters

The worker sends snapshots for several attempts in one PostgreSQL statement.
An executor can retain 32 recent attempts. It schedules a flush when 24 distinct
attempts have pending changes, and also flushes on the 150 ms timer and on exit.
This leaves room for arrivals while PostgreSQL is busy. Logs remain best effort.
A slow or unavailable database can still cause eviction.

The CSV includes two views of log traffic.

- `log_calls` and `log_rows` count SQL statements and rows affected during the
  timed window, from `pg_stat_statements`. A later write can update the same
  attempt. Execution time is separate from the CPU counters.
- `logged_attempts`, `log_entries` and `incomplete_logs` describe persisted
  snapshots for the measured tenant after a 350 ms grace period outside the
  timed window. Compare `logged_attempts` with `attempts`. A completely missing
  snapshot cannot carry an incomplete flag. The benchmark handlers emit two
  log entries per attempt.

The driver only resets statement statistics inside a fresh, disposable database
container. Raw JSONL also includes SQL counts, statement times, worker samples,
capacity and image names. Container CPU limits do not reserve CPU time. Small
changes can vary between runs on the same host.
