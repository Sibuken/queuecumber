<h1 align="center">
  <img src="docs/assets/queuecumber.svg" alt="Queuecumber — Durable workflows for Python" width="100%">
</h1>

<p align="center">
  <a href="https://pypi.org/project/queuecumber/"><img src="https://img.shields.io/badge/PyPI-0.9.1-34d5ac?labelColor=102d3a" alt="PyPI 0.9.1"></a>
  <a href="python/README.md"><img src="https://img.shields.io/badge/Python-3.14%20%7C%203.15-34d5ac?labelColor=102d3a" alt="Python 3.14 and 3.15"></a>
  <a href="https://github.com/Sibuken/queuecumber/actions/workflows/recovery.yml"><img src="https://github.com/Sibuken/queuecumber/actions/workflows/recovery.yml/badge.svg?branch=master" alt="Recovery tests"></a>
  <a href="LICENSE"><img src="https://img.shields.io/badge/license-Apache%202.0-34d5ac?labelColor=102d3a" alt="Apache License 2.0"></a>
</p>

<p align="center">
  <a href="#run-your-first-workflow">Quickstart</a> ·
  <a href="#architecture">Architecture</a> ·
  <a href="https://sibuken.github.io/queuecumber/en/">Documentation</a> ·
  <a href="https://sibuken.github.io/queuecumber/ru/">Russian documentation</a> ·
  <a href="examples/README.md">Examples</a> ·
  <a href="docs/site/en/guides/order-load.md">Benchmarks</a>
</p>

**Queuecumber runs Python workflows that can resume after a worker stops.** Write your steps as async functions. A Rust worker schedules them, and PostgreSQL records timers, decisions and results.

Take an order that needs a shipping label. Give the packing station two seconds to get ready, then generate the label. If the worker restarts during the wait, it reads the timer from PostgreSQL and picks up where it left off.

```python
from queuecumber import App, WorkflowContext

app = App("cloud")


@app.activity(name="orders.label.v1", idempotent=True)
async def label(order: str) -> str:
    return f"READY / {order.upper()}"


@app.workflow(name="orders.pack.v1")
async def pack(ctx: WorkflowContext, order: str) -> str:
    await ctx.sleep(seconds=2)
    return await label(order)
```

The **workflow** decides what happens next. The **activity** does the work. While the timer runs, the Python process is free to handle other orders.

## Run your first workflow

Clone the repository to try the example.

```sh
git clone https://github.com/Sibuken/queuecumber.git
cd queuecumber
```

**Just trying Python?** Run `uv run --isolated --locked python -m examples.hello.basic` for a [single local step](examples/hello/basic.py). It prints `READY / BOX-17` without starting any services.

**Want to see durable execution?** Use Docker Compose v2 with `--wait` support. The [complete example](examples/labels.py) builds the Rust worker, starts PostgreSQL and applies the migrations.

```sh
docker compose -f examples/labels.compose.yaml build worker
docker compose -f examples/labels.compose.yaml up -d --wait worker
docker compose -f examples/labels.compose.yaml run --rm --no-deps client
```

The client prints a run ID followed by `READY / BOX-17`. **Run the last command again.** You get the same ID because the client submits the order with the same idempotency key.

```python
handle = await client.start(pack, "box-17", idempotency_key="pack-box-17")
```

[Inspect the recorded history](docs/site/en/tutorial/first-workflow.md#4-check-the-history), then remove the tutorial containers and their database.

```sh
docker compose -f examples/labels.compose.yaml down -v
```

## Install Queuecumber

The 0.9.1 platform wheels bundle the Python SDK, executors, CLI, worker and journal migrations. Use CPython 3.14 or 3.15 on Linux with glibc 2.28 or newer (x86-64 or ARM64) or macOS (Apple Silicon). The target host needs no Rust toolchain.

```sh
uv venv --python 3.14
. .venv/bin/activate
uv pip install --only-binary=:all: 'queuecumber[postgres]>=0.9.1'
queuecumber --version
```

For [one local workflow](docs/site/en/tutorial/quickstart.md), omit `[postgres]`. For a restricted network, [prepare the wheels on a connected host](docs/site/en/deployment/host.md) and install them offline. Keep the environment active so the worker can launch the same Python interpreter.

**Upgrading from 0.5.0 or earlier?** Export any operator audit history you need before migrating. Revision 12 removes those records and keeps technical receipts for retries. Follow the [upgrade procedure](docs/site/en/deployment/upgrade.md) before switching workers and clients.

[Queuecumber 0.9.1](https://github.com/Sibuken/queuecumber/releases/tag/v0.9.1) lets you [recover a request after a lost response](docs/site/en/reference/client.md) and [change subscription permissions without restarting workers](docs/site/en/deployment/subscriptions.md). Before upgrading, [apply journal migration V19 and update your authorization callback](docs/site/en/deployment/upgrade.md).

**Upgrading from 0.8.x?** [Migrate the journal to V18](docs/site/en/deployment/upgrade.md) and roll out the new workers. If you use the supplied roles, reapply the grants from `queuecumber db sql roles`. The application outbox schema stays the same.

## Architecture

The Python client starts a run in PostgreSQL. A Rust worker claims the next command and sends it to a Python executor. When the label is ready, the worker records the result in PostgreSQL. Operators can inspect the run through the management gateway.

PostgreSQL also serves as the work queue. If a carrier publishes shipment updates to RabbitMQ, an optional [managed subscription](docs/site/en/reference/subscriptions.md) can turn each matching event into a typed signal for an existing run. A separate `.start()` rule can queue an independent workflow for each distinct event. The Rust worker acknowledges either action after PostgreSQL commits it.

[![The Rust worker runs Python handlers from the PostgreSQL queue and can start workflows or signal existing runs from RabbitMQ events.](docs/site/assets/architecture.svg)](docs/site/assets/architecture.svg)

[Open the full diagram](docs/site/assets/architecture.svg) · [Follow one order through the system](docs/site/en/concepts/architecture.md)

## Build a workflow for your application

| I want to… | Start here |
| --- | --- |
| Accept an order and queue work in the same transaction | [FastAPI and SQLAlchemy](examples/fastapi_sqlalchemy/README.md) |
| Keep the journal separate from application data | [Transactional outbox and delivery status](docs/site/en/backend/outbox.md) |
| Wait for approval or retry a failed lookup | [Signals](examples/hello/approval.py) and [retries](examples/hello/retry.py) |
| Start or signal workflows from RabbitMQ | [Managed subscriptions](examples/managed_subscriptions/README.md) · [Multi-site OpenStack example](examples/oslo/README.md) · [Operations](docs/site/en/deployment/subscriptions.md) · [Single-queue measurements](docs/site/en/guides/subscription-load.md) |
| Combine network calls with CPU-heavy work | [I/O, CPU and mixed workloads](examples/workloads/README.md) |
| Move a flow from Prefect | [Before and after](examples/from_prefect/README.md) |
| Compare single orders, batches and worker pool sizes | [FastAPI load test with Prefect Process](docs/site/en/guides/order-load.md) |
| Deploy workers | [Docker Compose and Kubernetes](examples/deployment/README.md) |

A worker can stop after an external service accepts a request but before PostgreSQL records the result. For effects such as charging a card, use a stable provider key or [reconcile the outcome](docs/site/en/guides/recovery.md) before retrying.

## See where the time went

Why did an order take seven seconds? In this run the stock lookup waited two seconds between attempts. Open an attempt to inspect its logs and trace.

[![Queuecumber dashboard showing a stock lookup retry between order lookup and label creation](docs/site/assets/panel/timeline.png)](docs/site/en/guides/inspect.md)

[Configure dashboard access](docs/site/en/deployment/access.md) · [Inspect a run](docs/site/en/guides/inspect.md) · [Diagnose a growing queue](docs/site/en/guides/queues.md) · [Understand replay](docs/site/en/concepts/execution.md)

## Contribute

Read the [development guide](docs/runbooks/development.md) for the repository layout, local setup and test suites. See [how to build the docs](docs/README.md) or [open an issue](https://github.com/Sibuken/queuecumber/issues).

Queuecumber is licensed under [Apache 2.0](LICENSE).
