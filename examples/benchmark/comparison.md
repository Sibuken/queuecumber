# Queuecumber and Prefect Process worker results

Each [FastAPI request](api.py) waits for the same carrier quote. The client starts a clock before sending the request. Start and finish measure elapsed time to entry and exit of the carrier function. Work measures the function itself. HTTP includes receiving the result. All latencies are in milliseconds.

| Simulated I/O × concurrency | Route | Count | Start p50 | Work p50 | Finish p50 | HTTP p50 | HTTP p95 | HTTP p99 | Requests/s |
|---|---|---:|---:|---:|---:|---:|---:|---:|---:|
| 10 ms × 1 | Direct FastAPI | 30 | 0.52 | 11.03 | 11.49 | 11.93 | 12.33 | 12.43 | 83.60 |
| 10 ms × 1 | Prefect Process | 30 | 1150.90 | 10.39 | 1161.11 | 1211.55 | 1278.63 | 1311.53 | 0.82 |
| 10 ms × 1 | Queuecumber | 30 | 21.67 | 11.26 | 33.15 | 61.12 | 110.86 | 110.95 | 11.92 |
| 100 ms × 4 | Direct FastAPI | 12 | 1.23 | 100.72 | 101.92 | 102.73 | 103.66 | 103.66 | 38.62 |
| 100 ms × 4 | Prefect Process | 12 | 1370.97 | 101.06 | 1471.28 | 1561.87 | 3072.37 | 3072.37 | 1.34 |
| 100 ms × 4 | Queuecumber | 12 | 41.56 | 100.68 | 142.24 | 170.18 | 328.22 | 328.22 | 12.29 |

The carrier function took about the same time in both systems. Most of the difference arose before the function started. This interval includes scheduling and getting an executor ready. A [Prefect Process worker](https://docs.prefect.io/v3/concepts/workers) starts a subprocess per flow. Queuecumber reuses warm Python processes. This experiment cannot isolate individual contributions to latency.

## Reproduce the experiment

Run from the repository root. Read the [measurement guide](README.md) for the polling, batching and clock adjustment details.

```sh
make bench-examples
make bench-examples BENCH_ARGS="--count 12 --concurrency 4 --delay-ms 100"
```

On December 20, 2026 the host ran CPython 3.14.11, PostgreSQL 15.20, FastAPI 0.165.2, Prefect 3.9.8 and Queuecumber 0.1.0 from a working tree based on 0862d81. A separate PostgreSQL soak test was running on the same host.

- The Prefect server and Process worker ran separately. The worker polled the quotes pool every 100 ms with a limit of two flows. All 42 measured flows had distinct process IDs within their runs, separate from FastAPI and the worker. Results were persisted to shared local storage.
- Queuecumber used a Docker worker with one workflow slot and two async activity slots. Both clients polled for completion every 50 ms.
- The two runs, qcex1b3c5e0299db and qcex9f2642e52440, excluded two warmups per route. We verified 126 order IDs and recomputed all percentiles from raw samples. With 12 observations p95 is the maximum. These short runs do not establish sustainable throughput.

## Choosing an execution model

Temporal and Celery are included for feature comparison only.

| System | Execution model | Recovery | Example use |
|---|---|---|---|
| [Queuecumber](../../docs/adr/003-workflow.md) | Python workflows and activities, Rust worker and PostgreSQL | History replay, leases and [review of uncertain effects](../../docs/site/en/guides/recovery.md) | Start fulfillment from a [transactional outbox](../fastapi_sqlalchemy/api.py) |
| [Prefect](https://docs.prefect.io/v3/concepts/deployments) | Python flows and tasks on configurable infrastructure | Retries and configurable [persistence and caching](https://docs.prefect.io/v3/advanced/results) | Schedule data pipelines and [request input](https://docs.prefect.io/v3/advanced/interactive) |
| [Temporal](https://docs.temporal.io/temporal-service) | Workflows, [activities](https://docs.temporal.io/activities), service and workers | Replay from [event history](https://docs.temporal.io/workflow-execution/event) and activity retries | Coordinate a long-running process with [signals and updates](https://docs.temporal.io/develop/python/message-passing) |
| [Celery](https://docs.celeryq.dev/en/stable/getting-started/backends-and-brokers/index.html) | Tasks, workers, broker and optional result backend | [Acknowledgment and retry settings](https://docs.celeryq.dev/en/stable/userguide/tasks.html) affect redelivery | Dispatch background jobs and compose [chains and groups](https://docs.celeryq.dev/en/stable/userguide/canvas.html) |
