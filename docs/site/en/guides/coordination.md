# Wait for approval and process a batch

Add the following handlers to the module that defines `app` and `pack` in [the tutorial](../tutorial/first-workflow.md). Register the updated catalog before submitting new work. Use a fresh tutorial database when experimenting.

## Wait for an external decision

```python
@app.workflow(name="orders.approve.v1", signals=(str,))
async def approve(ctx: WorkflowContext, order: str) -> str:
    decision = await ctx.wait_signal(str, timeout=3600)
    if decision != "approved":
        return "held"
    return await pack(order)
```

Start `approve` instead of `pack`. Once the client receives a handle, send the decision from an authorised process with `await client.signal(handle.run_id, "approved", signal_id="decision-17")`. If the sender loses the response, reuse `decision-17` and the same value. A signal received before the wait is stored. The timeout raises `TimeoutError` in the workflow.

## Process several orders

```python
@app.workflow(name="orders.batch.v1")
async def batch(ctx: WorkflowContext, orders: list[str]) -> int:
    rows = await ctx.gather(*(pack(order) for order in orders), concurrency=4)
    count = 0
    for row in rows:
        if row.error is None:
            count += 1
    return count
```

Each order gets its own run and history. The window allows up to four concurrent branches in this batch. Results follow input order even if the last order finishes first.

The parent returns a count. A successful parent can therefore contain failed children. Open the parent in the panel and inspect the failed positions before requesting a rerun with `failed_only=True`. This option requires the parent's input list to match the child inputs in order.

See the [SDK reference](../reference/python.md) for handles, cancellation and timeout scopes.
