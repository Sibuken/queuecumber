# Accept an order with FastAPI

A customer orders 11 units. A box holds 10. Return an order URL immediately and let a worker prepare a packing slip for two boxes. The API and worker use [separate databases](../guides/databases.md).

## 1. Start the application

Open the [API, workflow and storage code](../examples/orders.md) to follow along. Run the launcher from the repository root with Python 3.14, uv and Docker Compose v2. Keep the terminal open.

```bash
uv run --project examples --locked python -m examples.stack orders
```

Open the Swagger URL it prints. In another terminal set `BASE` to the same origin without `/docs`. Substitute the port from your terminal.

```bash
BASE=http://127.0.0.1:8000
curl -i "$BASE/orders" -H 'Content-Type: application/json' -d '{"order_id":"BOX-17","units":11}'
curl "$BASE/orders/BOX-17"
```

## 2. Check delivery and completion separately

POST returns `202` and `status_url`. Repeat GET until `boxes` is 2. A missing order returns `404`.

| Response | What happened |
| --- | --- |
| `pending` | The order and start request committed together. Delivery is outstanding. |
| `accepted` with `boxes: null` | The relay recorded a run ID. The packing slip is still missing. |
| `accepted` with `boxes: 2` | The order has a packing slip. Use the run ID for the full execution history. |
| `review` | Check [delivery and external effects](../guides/recovery.md) before resubmitting. |

Repeat the POST. The same status URL should lead to the same slip. Change `units` to 12 with the original ID. Expect `409` and the original order to remain intact.

## 3. Trace the transaction

[api.py](https://github.com/Sibuken/queuecumber/blob/master/examples/fastapi_sqlalchemy/api.py) creates one engine in FastAPI's lifespan and disposes it on shutdown. Each request owns a session. The endpoint validates input, inserts the order or compares an existing quantity, then calls `enqueue` before commit. An exception rolls back both writes.

[workflows.py](https://github.com/Sibuken/queuecumber/blob/master/examples/fastapi_sqlalchemy/workflows.py) calculates `(units + 9) // 10`. A unique order ID protects the slip if the activity repeats. The GET handler reads the application database, so the browser needs no access to the journal.

Press Ctrl+C in the launcher to remove both disposable databases. Before serving customers, add authentication and scope every order lookup to the caller. Replace startup table creation with migrations. Continue with [SQLAlchemy](sqlalchemy.md), [Redis](redis.md) or the [production checklist](../deployment/production.md).

## Start a workflow directly from an endpoint

If the endpoint only requests a label, it can return a run ID directly. This small alternative uses the journal with [the label handlers](../tutorial/first-workflow.md). Run it in a trusted local environment with a worker registered for `examples.labels:app`. Install FastAPI and uvicorn alongside the SDK. Save the code as `label_api.py` at the repository root.

```python
import os
from contextlib import asynccontextmanager
from dataclasses import dataclass
from uuid import UUID

from fastapi import FastAPI, HTTPException, Request
from sqlalchemy.exc import NoResultFound
from sqlalchemy.ext.asyncio import create_async_engine

from examples.labels import app, pack
from queuecumber import Client
from queuecumber.settings import SecretStr


@dataclass(frozen=True)
class Settings:
    journal_url: SecretStr = SecretStr(os.environ["JOURNAL_URL"])


@asynccontextmanager
async def lifespan(api: FastAPI):
    engine = create_async_engine(Settings().journal_url.get_secret_value())
    try:
        api.state.client = Client(app, "cloud", "shop", engine)
        yield
    finally:
        await engine.dispose()


api = FastAPI(lifespan=lifespan)


@api.post("/labels/{order_id}", status_code=202)
async def submit(order_id: str, request: Request):
    run = await request.app.state.client.start(
        pack, order_id, idempotency_key=f"pack-{order_id}"
    )
    return {"run_id": run.run_id, "status_url": f"/runs/{run.run_id}"}


@api.get("/runs/{run_id}")
async def status(run_id: UUID, request: Request):
    try:
        run = await request.app.state.client.get_run(str(run_id))
        return {"status": await run.status()}
    except NoResultFound as exc:
        raise HTTPException(404, "Unknown run") from exc
```

Set `JOURNAL_URL` to the client's `postgresql+psycopg://` connection URL and start `python -m uvicorn label_api:api`. In `/docs` submit `POST /labels/BOX-17` twice, compare the run IDs and follow `status_url` until you see `SUCCEEDED`. This version assumes one trusted tenant. Authenticate callers and verify ownership before exposing a run to a customer.
