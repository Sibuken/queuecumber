# Queuecumber by example

Start with one shipping label. Then follow an order from an HTTP request to a warehouse packing slip. Run the commands from the repository root with Python 3.14 or 3.15 and uv.

## Run your first workflow

```sh
uv run --locked python -m examples.hello.basic
# READY / BOX-17
```

Open [basic.py](hello/basic.py) and change the order number. This calls the Python SDK's `activate` with an empty history. It runs locally, without a database or worker. It does not record a run or execute activities.

## Choose a task

| Goal | Start here | Check the result |
|---|---|---|
| Recover from a temporary lookup failure | [Retry a read](hello/retry.py) | The second attempt returns the order ID |
| Route a carrier webhook by shipment ID | [Typed signal and retry](hello/webhook.py) | A new client gets the original receipt after completion |
| Import and attach disks in two regions | [Managed RabbitMQ subscriptions](managed_subscriptions/README.md) | Three deliveries create two runs and one inventory entry. Two attachments receive distinct signals |
| Connect OpenStack installations at runtime | [Nova notifications through RabbitMQ](oslo/README.md) | Two VMs share a UUID. West finishes another creation while east rotates credentials. |
| Resize a volume twice | [Signals by workflow ID](volume_events/__main__.py) | The second run rejects stale events and confirms 200 GiB |
| Wait for a manager | [Send a signal](hello/approval.py) | The order is approved, or expires after a minute |
| Accept an order and prepare it for shipping | [FastAPI and SQLAlchemy](fastapi_sqlalchemy/README.md) | Two submissions produce a single packing slip |
| Separate I/O, CPU and mixed workloads | [Plan steel cuts](workloads/README.md) | Check warehouse demand, minimize waste and verify both worker pools |
| Move a carrier quote from Prefect | [Compare both implementations](from_prefect/README.md) | Both return the same shipping label |
| Measure request latency | [Benchmark](benchmark/README.md) · [Results](benchmark/comparison.md) | See when work starts and when the HTTP client receives the result |
| Measure background order processing | [FastAPI order load test](benchmark/orders/README.md) | Compare HTTP 202 latency, status commits, CPU and memory for single orders and batches |

## Deploy a worker

Use [Docker Compose or Kubernetes](deployment/README.md) to connect a worker to an existing PostgreSQL journal. One running worker is enough to get started.

## Run with a worker

Use Docker Compose v2 on Linux or macOS. Run this setup once for the examples. FastAPI and Prefect live in a [separate environment](pyproject.toml).

```sh
uv sync --project examples --locked
examples/.venv/bin/python -m examples.stack retry
# BOX-17 found on attempt 2
examples/.venv/bin/python -m examples.stack approval
# BOX-17 approved
examples/.venv/bin/python -m examples.stack webhook
# PKG-17 signed by Sam
examples/.venv/bin/python -m examples.stack volume-events
# Second resize: 200 GiB
examples/.venv/bin/python -m examples.stack oslo
# east detached, queue preserved, west consumer unchanged
```

Try removing the call to `sdk.signal` in [approval.py](hello/approval.py) and raising the client timeout to 75 seconds. Watch the workflow expire after 60 seconds. Restore the call before running the checks.

The Oslo demo uses its own local PostgreSQL and two RabbitMQ brokers. It runs without OpenStack. Try `examples/.venv/bin/python -m examples.oslo.checks` for the offline fixtures.

The first run builds the Rust worker. Each command creates its own Compose project and PostgreSQL 15 databases, binds ports on localhost and removes the project on exit. The shared stack writes logs under `reports/`. Start with `compose.log` if a service fails to start. The standalone Oslo demo prints only the progress of the local setup and its checks.

## Find the code behind each example

- [application.py](application.py) configures the app and client. [catalog.py](catalog.py) registers the handlers that run in the worker.
- [stack.py](stack.py) starts temporary services and checks the examples. To run all checks, use `uv sync --locked --extra postgres` followed by `make test-examples`.
- [Labels](labels.py) accompanies the [first workflow tutorial](../docs/site/en/tutorial/first-workflow.md). Explore [snapshots](snapshot/__init__.py), [batch processing](vm_batch/__init__.py) and [scheduling](scheduler/__init__.py) for larger workflows.
- [lab](lab/) contains fixtures for the project's acceptance tests.
