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

## Choose a transaction boundary

**One database.** Pass `session=session` to `client.start` inside your existing SQLAlchemy transaction. A rollback removes both the order and its pending run. Wait for the result only after the transaction commits.

**Two databases.** Install `deploy/application.sql` in the order database. In the following fragment, `session` writes orders, `order` is your mapped record and `order.code` is a stable string.

```python
from queuecumber.outbox import enqueue

async with session.begin():
    session.add(order)
    await enqueue(session, client, pack, order.code, key=f"pack-{order.code}")
```

Run `queuecumber.outbox.relay(source, target)` separately with two idle psycopg connections in autocommit mode. A batch defaults to 32. The source can retry for 24 hours and the receiving key lasts 48 hours. Monitor `metrics(source)`. When `review` grows, compare the key and recorded run ID in both databases before issuing any new intent.

## Start a deliberate rerun

Use `client.rerun` with a new key and a reason when you have decided to create a new run. Check [external effects](recovery.md) first.
