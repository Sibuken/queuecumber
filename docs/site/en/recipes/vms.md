# Provision a batch of virtual machines

Give each VM its own child workflow. Store the provider's reservation ID before requesting the machine. On a confirmed refusal, release just that reservation. This example simulates the provider and deliberately rejects `db`.

```python
from queuecumber import ActivityError, App, WorkflowContext

app = App("cloud")


@app.activity(name="vm.reserve.v1", idempotent=True)
async def reserve(name: str) -> str:
    return "slot-" + name


@app.activity(name="vm.release.v1", idempotent=True)
async def release(slot: str) -> str:
    return slot


@app.activity(name="vm.create.v1")
async def create(slot: str) -> str:
    if slot == "slot-db":
        raise ActivityError("CAPACITY")
    return "vm-" + slot


@app.workflow(name="vm.one.v1")
async def machine(ctx: WorkflowContext, name: str) -> str:
    slot = await reserve(name)
    ctx.defer(release, slot)
    return await create(slot)


@app.workflow(name="vm.fleet.v1")
async def fleet(ctx: WorkflowContext, names: list[str]) -> list[str]:
    rows = await ctx.gather(*(machine(name) for name in names), concurrency=2)
    return [row.result if row.error is None else "failed" for row in rows]
```

Save as `fleet.py`. [Register and start the worker](../tutorial/first-workflow.md) with `QUEUECUMBER_APP=fleet:app`. From a client using this app, start `fleet` with `["web", "db", "cache"]`. Expect `["vm-slot-web", "failed", "vm-slot-cache"]`. Check the history of the second child for `vm.release.v1` with `slot-db`. A successful parent means the list is ready. Inspect each entry before switching traffic.

## Connect a provider

1. Scope names to a project. Pass the activity's `ctx.effect_id` as the operation key to a provider that supports it. Record the actual ID returned.
2. If the connection drops during creation, [reconcile the outcome](../guides/recovery.md) before freeing the slot. A running VM may already occupy it.
3. After confirmed creation, defer deletion with the machine ID if later steps can fail. Check readiness in a read-only activity. Use `await ctx.sleep(seconds=10)` between checks and bound the number of polls. [Compensations](../guides/saga.md) run in reverse order.

For additional failure cases see [the batch examples](../examples/coordination.md).
