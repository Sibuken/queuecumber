# Cancel a running order

A user closes the browser while a report is being exported. The HTTP connection closing does not cancel the run. Keep the ID and ask the client to cancel it only when the user explicitly abandons the export.

```python
async def request_stop(client, run_id):
    handle = await client.get_run(run_id)
    accepted = await client.cancel(run_id, timeout=5)
    return accepted, await handle.status()
```

A closed run returns `False`. A `True` response means the request was accepted. Check the [final state](../concepts/lifecycle.md) separately. The five seconds here bound the client request. They do not determine how long a running activity can take to stop.

## Give the activity a stopping point

The example builds a temporary report in memory. In a real export, stage each part under a private key, release resources in `finally` and publish only a complete file. Check for cancellation between bounded calls.

```python
import asyncio
from io import StringIO

from queuecumber import ActivityContext, App

app = App("cloud")


@app.activity(name="reports.export.v1", heartbeat_timeout=5, attempt_timeout=60)
async def export(ctx: ActivityContext, rows: list[str]) -> int:
    with StringIO() as staged:
        for row in rows:
            if ctx.cancel_requested:
                return 0
            await asyncio.sleep(0.1)
            staged.write(row + "\n")
            await ctx.heartbeat()
        return len(staged.getvalue())


@app.workflow(name="reports.build.v1")
async def build(rows: list[str]) -> int:
    return await export(rows)
```

Submit 100 short rows and request cancellation after the activity starts. `CANCELLING` can be brief. Verify `CANCELLED` and the absence of a published file. For synchronous code use `ctx.heartbeat_sync()`. A blocked provider call needs its own timeout because the handler cannot check the flag while blocked.

Pending timers and unstarted children can be cancelled immediately. Inspect children that have already started. A run in `NEEDS_REVIEW` still needs investigation. Cancellation does not undo a committed external write or guarantee that deferred compensations run. Use [explicit compensation](saga.md) for a business reversal and [drain](../deployment/shutdown.md) for worker maintenance.
