# Compare three FastAPI request paths

[Examples](../README.md) · [Background order load test](orders/README.md) · [Results and system comparison](comparison.md)

```sh
make bench-examples
make bench-examples BENCH_ARGS="--count 200 --concurrency 4 --delay-ms 100"
```

Run on an idle host. Defaults are 30 measured requests per route, concurrency 1 and 10 ms of simulated I/O. [One Uvicorn process](api.py) receives every request. Each path waits for the [same carrier quote](../from_prefect/job.py). The client verifies the returned label against a unique order ID.

| POST route | Execution |
| --- | --- |
| /run/direct | Inline coroutine with no durable state |
| /run/prefect | Deployment on a separate [Process worker](https://docs.prefect.io/v3/concepts/workers), local Prefect server with PostgreSQL |
| /run/queuecumber | PostgreSQL journal, separate Docker worker with one workflow and two async slots, client polling every 50 ms |

This compares end-to-end integrations. Prefect uses a process pool named quotes. Its worker polls every 100 ms and runs up to two flows at once. Each flow runs in a new subprocess with an uncached task. The API reads the persisted result from shared local storage and checks the task PID against its own PID and the worker PID. Both clients poll for completion every 50 ms. Measurements include scheduling, process startup and result retrieval. The direct path provides a baseline. No route returns early with 202.

[The driver](run.py) skips two warmups per route, rotates the route order after each round and sends batches with up to the configured concurrency. Throughput divides completions by active batch seconds per route. A failed request stops the run and leaves the status incomplete. Look in the printed directory for these files.

- `samples.jsonl` with individual measurements in milliseconds.
- `benchmark.json` with versions, configuration and nearest-rank p50, p95 and p99. For fewer than 100 requests p99 is the maximum.
- `comparison.md` with the table. Start and finish are relative to request dispatch. Work is the time inside the carrier function. HTTP uses the client's monotonic clock through response receipt.

Start and finish assume a local Docker host. Ten PostgreSQL probes estimate its clock offset using the shortest round trip. Half that round trip estimates uncertainty at calibration. Clock drift can affect these two metrics. Compare HTTP first and repeat the run before interpreting small differences.
