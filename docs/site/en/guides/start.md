# Start work safely

An order has been accepted, but the client lost the response. First decide whether you are recovering the same request or asking for new work.

## Recover the original run

Choose a stable key before making the first request. Use the same namespace, tenant, workflow, key and payload on retry. A conflicting payload is rejected. This example uses the [tutorial](../tutorial/first-workflow.md) handlers and a SQLAlchemy URL beginning with `postgresql+psycopg://`.

```python
from sqlalchemy.ext.asyncio import create_async_engine

from examples.labels import app, pack
from queuecumber import Client


async def submit(url: str, order: str) -> str:
    engine = create_async_engine(url)
    try:
        client = Client(app, "cloud", "shop", engine)
        handle = await client.start(pack, order, idempotency_key=f"pack-{order}")
        return handle.run_id
    finally:
        await engine.dispose()
```

Persist the returned ID. With a configured client, `handle = await client.get_run(run_id)` reopens the handle. Call `await handle.status()` to inspect it. A timeout in `handle.result(timeout=30)` stops the caller waiting. The workflow can still complete.

## Two databases

Use [the transactional outbox](../backend/outbox.md) when orders and workflow history live in different databases. Create `outbox = Outbox(app, "cloud", "shop")` using `from queuecumber.outbox import Outbox`. Insert the order and call `await outbox.enqueue(session, pack, order.code, key=f"pack-{order.code}")` inside the same order transaction. Return the order ID after commit. The relay records the run ID in `qc_starts.accepted` after delivery.

If the caller loses its response, check the existing order and its outbox row with the original key. A pending request can still be delivered. For a request in review, [reconcile both databases](restore.md) before resubmitting.

## Shared database

Pass `session=session` to `client.start` inside your existing SQLAlchemy transaction. A rollback removes both the order and its pending run. Wait for the result only after the transaction commits.

[Compare layouts](databases.md) or [try a SQLAlchemy transaction](../integrations/sqlalchemy.md).

## Start a deliberate rerun

Use `client.rerun` with a new key and a reason when you have decided to create a new run. Check [external effects](recovery.md) first.
