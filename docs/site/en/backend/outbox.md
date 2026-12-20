# Deliver workflow starts across databases

A warehouse API can commit an order while the journal is unavailable. The application stores a start request beside the order. A relay delivers that request to the journal and writes the run ID back to the application database.

```text
API ──▶ orders + qc_starts ──▶ relay ──▶ journal ──▶ worker
                     ▲           │
                     └── run ID ─┘
```

For a single database, including [separate schemas](../guides/databases.md), use a [shared SQLAlchemy transaction](../integrations/sqlalchemy.md). The outbox installer rejects any database containing the `queuecumber` schema.

## 1. Install the application table

[Migrate the journal](migrations.md) with the workflow handlers registered. In a separate shell, set `QUEUECUMBER_OUTBOX_DSN` to the application database with migration privileges. Run the following commands with the PostgreSQL extra installed.

```bash
queuecumber outbox migrate
queuecumber outbox status
```

The installer uses Alembic operations to create `qc_starts` and the partial index `qc_starts_due`. It leaves the application's Alembic history alone. You can also use `python -m queuecumber.outbox migrate`. To check the schema chosen by the connection, run the following query with each outbox role.

```sql
SELECT current_database(), current_schema(), current_schemas(false);
SELECT n.nspname, c.relname
FROM pg_catalog.pg_class AS c
JOIN pg_catalog.pg_namespace AS n ON n.oid = c.relnamespace
WHERE c.oid IN (to_regclass('qc_starts'), to_regclass('qc_starts_due'));
```

The installer, application and relay must resolve both names to the same objects. Check `search_path` if they differ. Grant the application `SELECT`, `INSERT` and `UPDATE` on the table. Grant the relay `SELECT` and `UPDATE` plus permission to start runs in the journal. Both roles need access to the schema.

## 2. Commit the order and intent

This example uses the tables and handlers from the [FastAPI order service](../integrations/fastapi.md). Supply the application's async engine. The order must have a unique ID. The full endpoint also checks the quantity on duplicate submissions.

```python
from sqlalchemy.ext.asyncio import AsyncSession

from examples.application import app
from examples.fastapi_sqlalchemy.storage import orders
from examples.fastapi_sqlalchemy.workflows import Parcel, fulfill
from queuecumber import Client
from queuecumber.outbox import enqueue


async def accept(engine, order_id: str, units: int) -> None:
    client = Client(app, "cloud", "shop", engine)
    async with AsyncSession(engine) as session, session.begin():
        await session.execute(orders.insert().values(id=order_id, units=units))
        await enqueue(
            session,
            client,
            fulfill,
            Parcel(order_id, units),
            key=f"pack-{order_id}",
        )
```

`enqueue` requires an active transaction and a nonempty key. It uses the client to validate the input and prepare a request, then writes through the supplied session. Rolling back removes both writes. The client in this example is bound to the business engine for request preparation only. Use a [journal client](client.md) for run status and results.

### Query delivery status with SQLAlchemy

Use `OutboxStart` with the application's session. The model has its own metadata. The installer above creates the table and index, so no migration needs to be added to your application. If Alembic autogeneration inspects all tables, exclude `qc_starts` from its scope to prevent a proposed drop.

Use all four key fields to find one request. The values below match the order example.

```python
from sqlalchemy import select

from queuecumber.outbox import OutboxStart


async def delivery_status(session, order_id: str):
    query = select(
        OutboxStart.accepted, OutboxStart.review, OutboxStart.attempts
    ).where(
        OutboxStart.namespace == "cloud",
        OutboxStart.tenant == "shop",
        OutboxStart.workflow == "demo.order.v1",
        OutboxStart.request_key == f"pack-{order_id}",
    )
    return (await session.execute(query)).one_or_none()
```

A missing row means the request was not found. A non-null `accepted` is the run ID. Otherwise, `review` distinguishes a request that needs attention from one awaiting delivery. Use `enqueue` for writes and leave delivery fields to the relay.

## 3. Start the relay

Give the relay two runtime connections. `QUEUECUMBER_OUTBOX_DSN` points to the application database. `QUEUECUMBER_DSN` points to the journal. Run the relay under a supervisor that restarts it after a connection failure.

```bash
queuecumber outbox relay --watch
```

Without `--watch` the command handles a batch of up to 32 requests. Check `queuecumber outbox status` from another terminal with just the application connection. On an empty outbox expect zero for `pending`, `review` and `lag_seconds`.

## 4. Check delivery

On a disposable setup, stop the relay and submit an order. Confirm that `pending` increases. Restart the relay and inspect the row in the orders database.

```sql
SELECT namespace, tenant, workflow, request_key, attempts, accepted, review, last_error
FROM qc_starts
WHERE namespace = 'cloud' AND tenant = 'shop'
  AND workflow = 'demo.order.v1' AND request_key = 'pack-BOX-17';
```

A non-null `accepted` is the run ID. The workflow can still be running. Temporary failures increase the retry delay up to 300 seconds. The delivery window is 24 hours and the receiving request key lasts 48 hours.

If `review` is true, compare the namespace, tenant, workflow and request key with `queuecumber.request_keys` in the journal. The relay can lose its connection after the journal commits but before the order database records the ID. [Reconcile the existing operation](../guides/restore.md) before considering a new key.
