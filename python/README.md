# Queuecumber

Define durable workflows and activities in Python. Queuecumber records progress in PostgreSQL 15 so another worker can resume a run after a restart.

This package contains the Python SDK, executors, database migrations and the transactional outbox utility. Running workflows also requires a compatible Queuecumber Rust worker. Get the worker and the Compose examples from the [project repository](https://github.com/Sibuken/queuecumber).

## Install

Use CPython 3.14 in a virtual environment.

```sh
python -m pip install queuecumber
```

For the PostgreSQL client, worker, migrations, management API and outbox, install the PostgreSQL extra. It includes SQLAlchemy, psycopg and Alembic.

```sh
python -m pip install 'queuecumber[postgres]'
```

### Upgrading to 0.3.0

Install `queuecumber[postgres]~=0.3.0` for PostgreSQL deployments and build the Rust worker from the [v0.3.0 tag](https://github.com/Sibuken/queuecumber/tree/v0.3.0). The journal stays at Alembic revision `0001_journal` for users upgrading from 0.2.0. See the [release notes](https://github.com/Sibuken/queuecumber/blob/v0.3.0/docs/releases/0.3.0.md).

If you still run 0.1.0, follow the [0.2.0 migration guide](https://github.com/Sibuken/queuecumber/blob/v0.2.0/docs/releases/0.2.0.md) first. Back up the journal and rehearse the migration on a copy.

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
from queuecumber.backends.postgresql import PostgreSQLBackend

client = Client(app, "cloud", "shop", backend=PostgreSQLBackend(engine))
```

The client validates inputs and checks permissions. A `queuecumber.backends.Backend` implements command execution and scoped reads. PostgreSQL is the only supported persistent backend for the worker.

## Keep application data separate

Use a dedicated PostgreSQL database for Queuecumber. The application database only needs the outbox table and its index. Configure `QUEUECUMBER_OUTBOX_DSN` for the application database, then install the table with the SDK.

```sh
python -m queuecumber.outbox migrate
python -m queuecumber.outbox status
```

Query delivery state with the SQLAlchemy model `queuecumber.outbox.OutboxStart` in the business database. The outbox installer manages the table independently of your application migrations.

Use `queuecumber.outbox.enqueue` inside the same SQLAlchemy transaction as the business change. Run the relay separately with access to both databases. Review [transaction boundaries](https://sibuken.github.io/queuecumber/en/guides/start.html) and [retry safety](https://sibuken.github.io/queuecumber/en/guides/recovery.html) before sending external requests.

[English documentation](https://sibuken.github.io/queuecumber/en/) · [Russian documentation](https://sibuken.github.io/queuecumber/ru/)
