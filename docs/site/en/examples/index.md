# Browse the examples

Choose a scenario and open a file tab to read or copy its source. The code comes from the repository’s [examples directory](https://github.com/Sibuken/queuecumber/tree/master/examples). Run the commands from the repository root.

## Choose a scenario

| Example | What to check |
| --- | --- |
| [First workflow, retries and approval](hello.md) | Generate a label locally, retry a failed lookup or approve an order with a signal. |
| [Route storage events by workflow ID](volume-events.md) | Retry a webhook after a second resize starts and reject a late event. |
| [Attach disks through two brokers](managed-subscriptions.md) | Route two formats with identical provider IDs to different workflows. |
| [Integration tests with PostgreSQL](../guides/testing-postgres.md) | Verify transaction isolation, rollback and a worker retry with pytest. |
| [FastAPI and SQLAlchemy](orders.md) | Submit an order twice and check that the warehouse issues one packing slip. |
| [I/O, CPU and mixed workloads](workloads.md) | Read demand from two warehouses and find a cutting plan with no waste. |
| [Migrate a Prefect flow](prefect.md) | Compare two implementations of the same carrier lookup. |
| [Request latency](benchmark.md) | Compare a direct call, a Prefect Process worker and a Queuecumber worker. |
| [Snapshots, batches and quotas](coordination.md) | Inspect recovery, compensation and resource limits in the workflow code. |
| [Compose and Kubernetes](deployment.md) | Choose a worker manifest for an existing journal. |
| [Shared application and launcher](stack.md) | Trace worker registration, connection settings and startup. |

## Run locally

Use Python 3.14 or 3.15 and uv. If you already have the repository, skip the first two commands.

```bash
git clone https://github.com/Sibuken/queuecumber.git
cd queuecumber
uv run --locked python -m examples.hello.basic
```

Expect `READY / BOX-17`. This example runs entirely in Python.

## Run with a worker

Start Docker with Compose v2 on Linux or macOS. The `examples.stack` commands use a separate Python environment. The first run builds the worker image. Each run creates a temporary Compose project, binds ports on localhost and removes the project on exit. The launcher prints a directory under `reports/`. Check `compose.log` there if startup fails.
