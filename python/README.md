# Queuecumber

Define durable workflows and activities in Python. Queuecumber records progress in PostgreSQL 15 so another worker can resume a run after a restart.

The platform wheel includes the Python SDK, executors, the compiled `queuecumber` CLI and worker, and the journal migrations. The SDK and worker have the same version. Installing the wheel requires no Rust toolchain.

## Upgrading from 0.5.0

Export any operator audit history you need before migrating. Revision 12 removes operator metadata. Update clients to omit `reason` from management commands. Read the [upgrade guide](https://github.com/Sibuken/queuecumber/blob/v0.6.1/docs/site/en/deployment/upgrade.md) before switching workers.

## Install

Use CPython 3.14 or 3.15 in an activated virtual environment on Linux (glibc 2.28 or newer, x86-64 or ARM64) or macOS (Apple Silicon). Keep the environment's `bin` directory first on `PATH` so the worker can launch its Python executors.

```sh
python -m pip install --only-binary=:all: 'queuecumber>=0.6.1'
queuecumber --version
```

For the PostgreSQL client, manual start callbacks and outbox, install the PostgreSQL extra. It supports SQLAlchemy 2.0 from 2.0.44 and the 2.1 series, with asyncio and psycopg.

```sh
python -m pip install --only-binary=:all: 'queuecumber[postgres]>=0.6.1'
```

### Install without internet access

On a connected machine with the same OS, architecture, C library and Python version, download the wheels for Queuecumber and all dependencies.

```sh
python -m pip download --only-binary=:all: --dest wheelhouse 'queuecumber[postgres]==0.6.1'
```

Transfer `wheelhouse/` to the target and install from that directory.

```sh
python -m pip install --no-index --only-binary=:all: --find-links=wheelhouse 'queuecumber[postgres]==0.6.1'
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
