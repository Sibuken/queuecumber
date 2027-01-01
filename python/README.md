# Queuecumber

Define durable workflows and activities in Python. Queuecumber records progress in PostgreSQL 15 so another worker can resume a run after a restart.

The platform wheel includes the Python SDK, executors, the compiled `queuecumber` CLI and worker, and the journal migrations. The SDK and worker have the same version. Installing the wheel requires no Rust toolchain.

## New in 0.9.1

Recover operations with `find_runs_by_key`, `get_run_keys`, `get_run_details` and
`list_workflow_runs`. All four reads can join the application's SQLAlchemy transaction.
[Read the SDK contract](https://github.com/Sibuken/queuecumber/blob/v0.9.1/docs/site/en/reference/client.md)
before using retained decisions for automatic compensation.

Use `queuecumber subscriptions policy-request` and `policy-status` to change worker
permissions without restarting other readers. Upgrade the SDK and worker together.
Back up the journal, run `queuecumber db migrate` to V19 and reapply the output of
`queuecumber db sql roles`. Follow the
[operator guide](https://github.com/Sibuken/queuecumber/blob/v0.9.1/docs/site/en/deployment/subscriptions.md)
before enabling versioned policies for the first time.

## Event starts in 0.9.0

An explicit `.start()` rule queues a workflow once per source event, even when executors are offline. Use `client.subscriptions.validate` to check worker placement before registration. Opt into concurrent delivery for independent events. By default the reader handles one message at a time.

To upgrade from 0.8.x, back up the journal and run `queuecumber db migrate` as its owner. Reapply the grants from `queuecumber db sql roles` for management diagnostics. Existing signal rules keep their behavior. The application outbox schema stays the same.

## Managed subscriptions

[Managed RabbitMQ subscriptions](https://github.com/Sibuken/queuecumber/blob/v0.9.1/docs/site/en/reference/subscriptions.md) start independent workflows or send typed signals to existing runs. Register sources at runtime, test rules offline and rotate credentials without restarting unrelated consumers. The [deployment guide](https://github.com/Sibuken/queuecumber/blob/v0.9.1/docs/site/en/deployment/subscriptions.md) covers worker policy, TLS and application-owned credentials.

## Upgrading from 0.7.x

Back up the journal. Run `queuecumber db migrate` with the new binary and your application registry to reach V19. Reapply the grants from `queuecumber db sql roles` if you use the supplied roles. Upgrade workers and clients before enabling readers. The application outbox schema stays the same.

## Upgrading from 0.6.x

Run `queuecumber db migrate` with the new binary and your application registry to reach V19. V13 adds an index on open runs and receipts for signals addressed by workflow ID. Schedule a maintenance window and reapply the grants from `queuecumber db sql roles` if you use `qc_worker`. The application outbox schema stays the same.

See [two resizes of one volume](https://github.com/Sibuken/queuecumber/blob/v0.9.1/docs/site/en/examples/volume-events.md) for a typed signal, a lost acknowledgement and a guarded retry.

## Upgrading from 0.5.0

Export any operator audit history you need before migrating. Revision 12 removes operator metadata. Update clients to omit `reason` from management commands. Read the [upgrade guide](https://github.com/Sibuken/queuecumber/blob/v0.9.1/docs/site/en/deployment/upgrade.md) before switching workers.

## Install

Use CPython 3.14 or 3.15 in an activated virtual environment on Linux (glibc 2.28 or newer, x86-64 or ARM64) or macOS (Apple Silicon). Keep the environment's `bin` directory first on `PATH` so the worker can launch its Python executors.

```sh
python -m pip install --only-binary=:all: 'queuecumber>=0.9.1'
queuecumber --version
```

For the PostgreSQL client, manual start callbacks and outbox, install the PostgreSQL extra. It supports SQLAlchemy 2.0 from 2.0.44 and the 2.1 series, with asyncio and psycopg.

```sh
python -m pip install --only-binary=:all: 'queuecumber[postgres]>=0.9.1'
```

### Install without internet access

On a connected machine with the same OS, architecture, C library and Python version, download the wheels for Queuecumber and all dependencies.

```sh
python -m pip download --only-binary=:all: --dest wheelhouse 'queuecumber[postgres]==0.9.1'
```

Transfer `wheelhouse/` to the target and install from that directory.

```sh
python -m pip install --no-index --only-binary=:all: --find-links=wheelhouse 'queuecumber[postgres]==0.9.1'
python -m pip check
queuecumber --version
```

**Queuecumber is in Beta.** The 0.4.0 wheel and earlier releases shipped the SDK separately. Review the [upgrade guide](https://sibuken.github.io/queuecumber/en/deployment/upgrade.html) and [journal migrations](https://sibuken.github.io/queuecumber/en/backend/migrations.html) before switching workers.

## Define a workflow

```python
from queuecumber import App, WorkflowContext

app = App("cloud")


@app.workflow(name="orders.label.v1")
async def label(ctx: WorkflowContext, order: str) -> str:
    return f"READY / {order}"
```

Follow [Your first workflow](https://sibuken.github.io/queuecumber/en/tutorial/first-workflow.html) to register handlers, start a worker and inspect the resulting history.

## Choose the client backend

Pass a SQLAlchemy async engine to `Client(app, "cloud", "shop", engine)` or select PostgreSQL explicitly. Both forms use the same caller-owned pool.

```python
from queuecumber import Client
from queuecumber.postgres import Postgres

client = Client(app, "cloud", "shop", backend=Postgres(engine))
```

The client validates inputs and checks permissions. A `queuecumber.Backend` implements command execution and scoped reads. PostgreSQL is the only supported persistent backend for the worker.

## Keep application data separate

Use a dedicated PostgreSQL database for Queuecumber. The application database only needs the outbox table and its index. Configure `QUEUECUMBER_OUTBOX_DSN` for the application database, then install the table with the Queuecumber binary.

```sh
queuecumber outbox migrate
queuecumber outbox status
```

Query delivery state with the SQLAlchemy model `queuecumber.outbox.OutboxStart` in the business database. The outbox installer manages the table independently of your application migrations.

Create a producer without journal credentials. Use the same SQLAlchemy session for the order and its start request.

```python
from queuecumber.outbox import Outbox

outbox = Outbox(app, "cloud", "shop")
async with session.begin():
    session.add(order)
    await outbox.enqueue(session, label, order.code, key=f"label-{order.code}")
```

Read one delivery with `await outbox.get(session, label, key=f"label-{order.code}")`. Run the relay separately with access to both databases. Review [transaction boundaries](https://sibuken.github.io/queuecumber/en/guides/start.html) and [retry safety](https://sibuken.github.io/queuecumber/en/guides/recovery.html) before sending external requests.

[English documentation](https://sibuken.github.io/queuecumber/en/) · [Russian documentation](https://sibuken.github.io/queuecumber/ru/)
