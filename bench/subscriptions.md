# Measuring managed subscriptions

Use an idle Docker host with Compose v2, a full Git checkout containing the 0.7.2 baseline, the pinned Rust toolchain, Python 3.14 and uv. The scripts provision private journals, random loopback ports and independent Compose projects. They never use an application DSN. Run one matrix at a time because the worker image tags are local to the host.

```sh
uv sync --locked --extra postgres --no-install-project
cargo build --locked
make bench-subscriptions MS_MATRIX=reports/ms4/trial BENCH_ARGS="--smoke"
make verify-ms4
```

For a short comparison run `make bench-subscriptions MS_MATRIX=reports/ms4/quick BENCH_ARGS="--quick --modes I3 M P R-owner H"`. It uses a ten-second warmup and a single 45-second measurement per scenario (54 seconds for takeover). Quick and smoke runs are excluded from the full report. H is opt-in. It sends 1,000 matching messages/s alongside 25 workflows/s across 100 queues. Check elapsed time, commit latency and backlog to distinguish offered traffic from sustained delivery. After H the harness also samples subscription sessions after 22 seconds without new publications. With V17 workers expect at most two connections per reader at this point, one for control and one for delivery. This cooldown is outside the measurement window.

The smoke pass checks provisioning and delivery. The full command repeats all subscription acceptance tests, verifies an offline wheel, runs the example on two brokers, and measures 13 scenarios three times. Each measurement has a 60-second warmup and a 300-second window. Allow at least 3 hours 54 minutes for the timed windows, plus build, provisioning, recovery and teardown. For a new attempt use a fresh `MS_MATRIX` directory. Interrupted runs resume at the next missing row using matching image IDs. Preserve the baseline commit and image digests together with the results.

## Independent starts on one busy queue

Run `.venv/bin/python -m bench.subscription_starts` after the sync and build steps above. It provisions the same disposable lab as the delivery tests. It uses one queue and a subscriptions-only worker, sequentially testing widths 1 and 4. Each JSON line includes the raw follower latencies, nearest-rank percentiles, burst admission rate and journal WAL per start. The command checks for unexpected dead letters, missing runs and missing request keys. See [the measurement method and results](../docs/site/en/guides/subscription-load.md).

## What to compare

- B0 uses commit `039e69d6789c507a201ac4bb977d0650fa2693ba`. B1 uses the candidate without subscription definitions. B2 adds one definition with an empty registry.
- I1, I2 and I3 measure idle ownership of 1, 10 and 100 queues. The regular limit is 20 assignments per replica. R-owner uses 32 to leave room for takeover.
- F and M target 1,000 messages/s across two RabbitMQ brokers. F filters all messages locally. M matches one percent and runs the same control workload as B0, B1 and B2. The offered control rate is 25 workflows/s, batch size one. This comparison measures latency under a fixed load. It cannot establish peak throughput.
- D matches 100 messages/s, with 10 percent duplicate keys. P targets the same rate and increases bodies from 1 to 16 to 64 KiB. An 800 ms journal lock exceeds the driver's 500 ms lock timeout to exercise recovery.
- R-rotate changes 20 credential versions. R-broker stops and starts one broker application. R-owner kills the busiest worker. Each fault has a separate run.

All worker replicas have one CPU, 640 MiB of memory and one executor slot. The journal has three CPUs and 2 GiB. Each broker has one CPU and 1 GiB. The ordinary pool size is eight and each worker has one subscription control slot and four separate dispatch slots. The 0.8.0 baseline used two and four respectively. Workflow log storage is disabled. Active modes create one long-lived recipient per instance. Control latency uses timestamps from the same PostgreSQL server. The host samples the owner distribution every half-second, except while executing management operations.

## Artifacts and gates

`reports/ms4/matrix` holds one JSON file per window, `summary.csv` with flattened counters, `summary.json` with medians and budgets, and `summary.md` with all control p99 observations. To regenerate the aggregate, use `.venv/bin/python -m bench.subscription_report reports/ms4/matrix`. SQL calls and affected rows are separate. The legacy CSV column `observed_renew_rows` counts assignment confirmations on workers. `renew_rows` counts physical lease updates in PostgreSQL. With V17 the two values can differ. Nested statement times overlap their callers. Resource snapshots exclude the worker lost in R-owner from CPU deltas. Process PSS and RSS are end-of-window observations. Cgroup peaks include startup and sampling. The theoretical maximum number of in-flight deliveries comes from the actual channel count and broker credit.

Key reconciliation compares the full set of projected signal IDs. A filtered message must not invoke journal dispatch. A pressure retry counts as an additional receipt by the reader, and only the accepted delivery advances the signal count. ACK latency ends at the local socket write. Check queue depth, redeliveries and signal reconciliation together.

The report exits unsuccessfully if the median completed rate falls by more than five percent or the median workflow p99 rises by more than five percent in B1 versus B0. The p99 budget for M versus B1 is ten percent. When exceeded, preserve the original series and measure another three repetitions under the same conditions.

```sh
make bench-subscriptions MS_MATRIX=reports/ms4/recheck BENCH_ARGS="--modes B0 B1 M"
.venv/bin/python -m bench.subscription_report reports/ms4/recheck --recheck
```
