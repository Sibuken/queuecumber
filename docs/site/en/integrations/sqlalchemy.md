# Commit an order and its workflow together

Choose the transaction boundary before writing the endpoint. If the order and journal share a PostgreSQL database, you can insert the order and create its run in one transaction. With separate databases use the [outbox](../backend/outbox.md).

## Use one AsyncSession

The [PostgreSQL backend](../backend/client.md) executes the start on the supplied `AsyncSession`. The caller commits or rolls it back. Without `session=`, the backend opens its own transaction on the engine. Bind the session to the same database that holds the journal.

Start with the handlers from [the label tutorial](../tutorial/first-workflow.md). In the same database, create a table with your application migration.

```sql
CREATE TABLE public.orders (
    id text PRIMARY KEY,
    units integer NOT NULL CHECK (units > 0)
);
```

The function below accepts a SQLAlchemy async engine with a `postgresql+psycopg://` URL. Grant the application access to its orders and the journal operations it uses.

```python
from sqlalchemy import text
from sqlalchemy.ext.asyncio import AsyncSession

from examples.labels import app, pack
from queuecumber import Client


async def place(engine, order_id: str, units: int) -> str:
    client = Client(app, "cloud", "shop", engine)
    params = {"id": order_id, "units": units}
    async with AsyncSession(engine) as session, session.begin():
        await session.execute(
            text(
                "INSERT INTO public.orders (id, units) VALUES (:id, :units) "
                "ON CONFLICT (id) DO NOTHING"
            ),
            params,
        )
        saved = await session.scalar(
            text("SELECT units FROM public.orders WHERE id = :id FOR UPDATE"),
            {"id": order_id},
        )
        if saved != units:
            raise ValueError("Conflicting quantity")
        handle = await client.start(
            pack, order_id, session=session, idempotency_key=f"pack-{order_id}"
        )
    return handle.run_id
```

The transaction exits before the caller receives the ID. An exception during `client.start` rolls back the insert. Waiting for `handle.result()` inside the transaction would leave the worker waiting for your commit.

## Verify the boundary

1. Call `await place(engine, "BOX-17", 11)` twice. Both calls should return the same ID while the request key is retained.
2. Submit the same ID with 12 units. Map `ValueError` to an HTTP conflict. The saved quantity stays at 11.
3. For a fresh order, raise an exception immediately after `client.start` inside the transaction. Check from another connection that neither the order nor a request key was committed.

Keep one engine per application process and create a session per transaction. Dispose the engine in the application's shutdown hook. In a separate schema qualify `shop.orders` in both statements. For two databases, follow the [FastAPI example](fastapi.md) and return a status URL until the relay has a run ID.
