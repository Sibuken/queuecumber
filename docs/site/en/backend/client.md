# Connect a client to PostgreSQL

A backend is the part of the Python client that sends commands and reads run state. The worker uses PostgreSQL to store the journal, timers and leases. PostgreSQL is the supported database for durable execution. [Redis](../integrations/redis.md) can supply data to an activity.

## Choose a starting point

| What you need | Setup |
| --- | --- |
| Run a local calculation with no database | [Base SDK and `activate`](../tutorial/quickstart.md) |
| Try a worker with disposable PostgreSQL | [Label tutorial](../tutorial/first-workflow.md) |
| Connect an existing application | Choose a [database layout](../guides/databases.md) and [migrate the journal](migrations.md) |
| Commit an order and start together in one database | [Share a SQLAlchemy session](../integrations/sqlalchemy.md) |
| Keep the journal in a different database | [Transactional outbox](outbox.md) |

Install the PostgreSQL extra in each Python environment that uses the database. It includes psycopg and supports SQLAlchemy 2.0 from 2.0.44 and the 2.1 series. Use the first command for an installed package or the second for development from the repository root with Rust installed.

```bash
uv pip install --only-binary=:all: 'queuecumber[postgres]>=0.7.1'
uv sync --locked --extra postgres
```

## Start an order from Python

Use a migrated journal and a worker running `examples.labels:app`. Save this script in the repository root. Set `JOURNAL_URL` in the client process to a SQLAlchemy URL such as `postgresql+psycopg://shop@127.0.0.1/qc`. The client login needs access to the journal. Keep the migration credentials separate.

```python
import asyncio
import os
from dataclasses import dataclass

from sqlalchemy.ext.asyncio import create_async_engine

from examples.labels import app, pack
from queuecumber import Client
from queuecumber.postgres import Postgres
from queuecumber.settings import SecretStr


@dataclass(frozen=True)
class Settings:
    journal_url: SecretStr = SecretStr(os.environ["JOURNAL_URL"])


async def main() -> None:
    engine = create_async_engine(Settings().journal_url.get_secret_value())
    try:
        backend = Postgres(engine)
        client = Client(app, "cloud", "shop", backend=backend)
        try:
            run = await client.start(pack, "box-17", idempotency_key="pack-box-17")
            print(run.run_id)
            print(await run.result(timeout=30))
        finally:
            await client.aclose()
    finally:
        await engine.dispose()


if __name__ == "__main__":
    asyncio.run(main())
```

Expect a run ID and `READY / BOX-17`. A second call with the same input and key returns the original run while the key is retained. For a service, create the engine once at startup and dispose it at shutdown, as in [FastAPI](../integrations/fastapi.md).

## Use an existing engine

`Client(app, "cloud", "shop", engine)` constructs the same `Postgres` internally. Choose exactly one of `engine` or `backend=`. Supplying both or neither raises `TypeError`. The application owns the engine and its connection pool.

| Connection | Format | Used by |
| --- | --- | --- |
| SQLAlchemy `AsyncEngine` | `postgresql+psycopg://…` | Application code, including `JOURNAL_URL` in this example |
| `QUEUECUMBER_DSN` | `postgresql://…` | Worker queries and the relay's destination |
| `QUEUECUMBER_LISTEN_DSN` | `postgresql://…` | Direct journal connection for migrations or worker notifications |
| `QUEUECUMBER_OUTBOX_DSN` | `postgresql://…` | Outbox commands in the application database |

`JOURNAL_URL` belongs to the example. Creating a client requires an engine or backend even when the worker environment variables are set.

## What the backend does

The client validates the input and registered handler and calls your optional authorization callback. The backend applies commands and reads results scoped to the namespace and tenant. An application can supply a [test backend](contract.md) to check its calls without PostgreSQL. That choice affects the Python client only. The Rust worker still connects to its configured journal.
