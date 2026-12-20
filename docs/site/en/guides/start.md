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

## Recommended setup with two databases

Keep orders and one additional table, `qc_starts`, with its index in the application database. Use a separate Queuecumber database for the queue, history and timers. Both databases can share a PostgreSQL server. Set [environment variables](../reference/configuration.md) separately for each role.

1. Set `QUEUECUMBER_APP` and the technical database's `QUEUECUMBER_LISTEN_DSN` for the Queuecumber migrator. Run `queuecumber db migrate`.
2. Set only `QUEUECUMBER_OUTBOX_DSN` for the application database migrator. Run `queuecumber outbox migrate`. With the Python wheel, you can also run `python -m queuecumber.outbox migrate`.
3. The application and relay must resolve the same `qc_starts` table through their `search_path`. Grant SELECT, INSERT and UPDATE to the application and SELECT and UPDATE to the relay. Workers can receive tasks without connecting to the application database.

In this fragment, `session` writes orders, `order` is your mapped record and `order.code` is a stable string. The `enqueue` function uses the client to prepare the request and writes only through the supplied session. Rolling back also removes the pending request.

```python
from queuecumber.outbox import enqueue

async with session.begin():
    session.add(order)
    await enqueue(session, client, pack, order.code, key=f"pack-{order.code}")
```

Give the relay `QUEUECUMBER_OUTBOX_DSN` for the application database and `QUEUECUMBER_DSN` for the technical database. Use separate runtime credentials. Run the process under a supervisor that restarts it after a connection failure.

```sh
queuecumber outbox relay --watch
```

Without `--watch`, the command processes one batch of up to 32 requests. In another terminal, run `queuecumber outbox status` with access to the application database. Check `pending`, `review` and `lag_seconds`. The delivery window is 24 hours and the receiving key lasts 48 hours. After acknowledgement, `accepted` holds the run ID. If `review` grows, [reconcile both databases](restore.md) before resubmitting.

## Shared database for local use

**One database.** Pass `session=session` to `client.start` inside your existing SQLAlchemy transaction. A rollback removes both the order and its pending run. Wait for the result only after the transaction commits.

## Start a deliberate rerun

Use `client.rerun` with a new key and a reason when you have decided to create a new run. Check [external effects](recovery.md) first.
