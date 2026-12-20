# Your first workflow

A warehouse receives order `box-17`. Give the packing station two seconds to prepare, then generate a label. If the client misses the response, it must be able to ask again without creating a second order.

You need Git and Docker Compose v2 with `--wait` support. Use a checkout containing `examples/labels.compose.yaml`. All commands below run from the repository root after cloning. If you already have the source, skip the first two commands.

## 1. Start the worker

```bash
git clone https://github.com/Sibuken/queuecumber.git
cd queuecumber
docker compose -f examples/labels.compose.yaml build worker
docker compose -f examples/labels.compose.yaml up -d --wait worker
```

The first build compiles Rust. Compose starts PostgreSQL, runs the schema migration once and waits for the worker to become ready. A completed `migrate` container with exit code 0 is expected.

## 2. Submit the order

```bash
docker compose -f examples/labels.compose.yaml run --rm --no-deps client
```

The first line of the result is a UUID. The second should read `READY / BOX-17`. Copy the UUID and repeat the command. The new client process prints the same UUID and result. The second call can return immediately because the first run has closed.

## 3. Read the workflow

Open `examples/labels.py`. These are the two handlers you just ran.

```python
import asyncio

from sqlalchemy.ext.asyncio import create_async_engine

from queuecumber import App, Client, WorkflowContext
from queuecumber.settings import JournalSettings

app = App("cloud")


@app.activity(name="orders.label.v1", idempotent=True)
async def label(order: str) -> str:
    """Format a printable order label."""
    return f"READY / {order.upper()}"


@app.workflow(name="orders.pack.v1")
async def pack(ctx: WorkflowContext, order: str) -> str:
    """Prepare the order for dispatch."""
    await ctx.sleep(seconds=2)
    return await label(order)
```

`pack` describes the order of steps. Its timer is stored in PostgreSQL, freeing the Python executor during the wait. The activity `label` returns a string. It is safe to repeat because it only computes a value. Sending the label to a physical printer would require a separate safeguard against duplicate printing.

The client uses `await client.start(pack, "box-17", idempotency_key="pack-box-17")`. That key is what tied the two submissions together. A different order needs its own key.

## 4. Check the history

```bash
docker compose -f examples/labels.compose.yaml exec -T db psql -U qc -c \
  "SELECT seq, data->>'event' AS event FROM queuecumber.history ORDER BY seq"
```

Find a single `WorkflowStarted` and a final `WorkflowSucceeded`. Between them are the recorded decisions and outcomes. Those entries allow a worker to reconstruct the workflow after a restart.

If startup fails, inspect `docker compose -f examples/labels.compose.yaml logs migrate worker`. If the client times out, check worker health and repeat the same client command.

## 5. Clean up

This removes the tutorial containers and their database. Save the history first if you need it.

```bash
docker compose -f examples/labels.compose.yaml down -v
```

Next, [follow the order through replay](../concepts/execution.md) or [connect your own client](../guides/start.md).

Continue the warehouse example by [accepting an order with FastAPI](../integrations/fastapi.md).
