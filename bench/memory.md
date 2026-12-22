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
Keep sharing opt-in and measure each application's latency and CPU costs
before changing its layout.
