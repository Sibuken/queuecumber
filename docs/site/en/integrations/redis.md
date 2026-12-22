# Read inventory through a Redis connection pool

A warehouse keeps a stock count in Redis. A workflow needs that count to plan a shipment. Let an activity read the value. On replay the workflow will see the recorded result even if the stock has changed.

## 1. Open a pool per executor

Install `redis` in the Python environment that imports the handlers, including the migration and worker images. Save the module below as `inventory.py`. Give the worker `REDIS_URL` through its secret configuration. Use a disposable Redis database for the exercise.

```python
import os
from dataclasses import dataclass

from redis.asyncio import Redis
from redis.exceptions import ConnectionError, TimeoutError

from queuecumber import (
    ActivityContext,
    App,
    Client,
    RetryPolicy,
    TemporaryFailure,
    WorkflowContext,
)
from queuecumber.settings import SecretStr


@dataclass(frozen=True)
class Settings:
    redis_url: SecretStr = SecretStr(os.environ["REDIS_URL"])


app = App("cloud")


@app.lifespan(pool="async_io")
async def inventory():
    client = Redis.from_url(
        Settings().redis_url.get_secret_value(),
        max_connections=4,
        socket_connect_timeout=1,
        socket_timeout=2,
        decode_responses=True,
    )
    try:
        yield client
    finally:
        await client.aclose()


@app.activity(
    name="stock.read.v1",
    pool="async_io",
    idempotent=True,
    attempt_timeout=10,
    retry=RetryPolicy(max_attempts=3),
)
async def read_stock(ctx: ActivityContext, sku: str) -> int:
    try:
        count = await ctx.resources.get(f"stock:{sku}")
    except (ConnectionError, TimeoutError) as exc:
        raise TemporaryFailure() from exc
    if count is None:
        raise ValueError("Missing stock count")
    return int(count)


@app.workflow(name="stock.check.v1")
async def stock(ctx: WorkflowContext, sku: str) -> int:
    return await read_stock(sku)
```

`Redis.from_url` owns its [connection pool](https://redis.readthedocs.io/en/stable/examples/asyncio_examples.html). The lifespan hook runs once per `async_io` executor. One hook yields the value available as `ctx.resources`. With several hooks on this pool, the resources are a tuple in registration order. Close the client on normal shutdown.

## 2. Read a known value

Set `QUEUECUMBER_APP=inventory:app` for the migrator and worker. Use a fresh journal and the [host setup](../deployment/host.md). Run `SET stock:BOX-17 11` in a Redis console connected to the test database. With an async SQLAlchemy engine connected to the journal, call `await check(engine)`.

```python
async def check(engine) -> int:
    client = Client(app, "cloud", "shop", engine)
    run = await client.start(stock, "BOX-17", idempotency_key="stock-check-1")
    return await run.result(timeout=45)
```

Expect `11`. Change the count to 8. Reopening the completed run returns 11. Use a new request key for a fresh observation. A missing key raises an error. This lets you distinguish an unknown stock level from a count of zero.

## 3. Bound failures

Connection errors and timeouts become retryable reads. Limit both socket waits and the activity attempt. Account for any retries in the Redis driver. Inspect the failed attempt if Redis stays unavailable. A repeated read may see a new value until the result is committed.

Two workers with three async executors each and four connections per pool can open up to 24 Redis connections. Include overlapping builds when [sizing pools](../deployment/scaling.md). To reserve stock, use a separate atomic operation with [duplicate protection](../concepts/guarantees.md).
