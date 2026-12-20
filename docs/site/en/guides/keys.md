# Choose a key for each kind of duplicate

A webhook is delivered twice. A second event requests the same inventory refresh while the first is running. A provider times out during a write. Each case needs a different key.

| Value | Scope and lifetime | Example |
| --- | --- | --- |
| `idempotency_key` | Namespace, tenant and workflow, while the key is retained. The same request returns the same run even after completion. | Provider event ID |
| `deduplication_key` | Within the same scope, joins a compatible open run. A new request key can start fresh work after closure. | Refresh one warehouse |
| `workflow_id` | Business reference stored with the run. Defaults to the run ID. It does not impose uniqueness. | Order number |
| `run_id` | One execution and history | Reconnect after a client timeout |
| `ctx.effect_id` | Logical external operation across attempts of a step | Provider request key |

## Receive a webhook

Authenticate the sender and verify the original request body before calling this function. Derive the tenant from trusted configuration. Use the event ID as the request key. Keep it out of the workflow input when two distinct events should join the same refresh.

```python
from queuecumber import App, WorkflowContext

app = App("cloud")


@app.workflow(name="stock.refresh.v1", deduplication_key=lambda warehouse: warehouse)
async def refresh(ctx: WorkflowContext, warehouse: str) -> str:
    await ctx.sleep(seconds=5)
    return warehouse


async def accept_event(client, event_id: str, warehouse: str) -> str:
    handle = await client.start(
        refresh,
        warehouse,
        workflow_id="inventory-" + warehouse,
        idempotency_key="supplier-" + event_id,
        request_ttl=86400,
    )
    return handle.run_id
```

Send `A/east` twice, then `B/east` before completion. All three should return the same ID. After completion `A/east` still returns that ID within the day, while `C/east` starts another run. Reusing `A` for `west` conflicts with the original request. A matching active key with a different input, registration or incompatible explicit workflow ID also conflicts.

The direct client leaves the request key without an expiry by default. Choose a positive `request_ttl` in seconds that covers the sender's retry window. Enforce permanent business uniqueness in your own table. When webhook data must commit with a start, use a [shared transaction](../integrations/sqlalchemy.md) or [outbox](../backend/outbox.md).
