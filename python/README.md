# Queuecumber

Define durable workflows and activities in Python. Queuecumber records progress in PostgreSQL 15 so another worker can resume a run after a restart.

This package contains the Python SDK, executors and SQLAlchemy outbox integration. Running workflows also requires a compatible Queuecumber Rust worker. Get the worker and the Compose examples from the [project repository](https://github.com/Sibuken/queuecumber).

## Install

Use CPython 3.14 in a virtual environment.

```sh
python -m pip install queuecumber
```

For the PostgreSQL client, manual start callbacks and outbox, install the PostgreSQL extra. It includes SQLAlchemy and psycopg. The standalone Rust binary serves the management HTTP API and runs the CLI.

```sh
python -m pip install 'queuecumber[postgres]'
```

### Match the SDK and the binary

**Queuecumber 0.4.0 is an Alpha release.** Build the Rust binary from [v0.4.0](https://github.com/Sibuken/queuecumber/tree/v0.4.0). It embeds the SQL migrations and requires a fresh PostgreSQL journal. Keep existing runs on their original worker and journal. Read the [upgrade notes](https://github.com/Sibuken/queuecumber/releases/tag/v0.4.0) and the [installation guide](https://sibuken.github.io/queuecumber/en/backend/migrations.html).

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
