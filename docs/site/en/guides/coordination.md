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

If the sender only knows a business reference, set `workflow_id` on submission and call `client.signal_by_workflow_id`. The [volume resize example](../examples/volume-events.md) shows when to pass `expected_run_id` and how a retry is handled after another run starts.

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

The parent returns a count. It can succeed even if a child fails. In **Runs → Requests**, enable **With errors** and expand `orders.batch.v1`. Here three orders succeeded and one failed. The filter shows just the failed order under the parent. You can also open the parent and select **View failed children** to inspect failures before retrying.

![Successful batch with three successes and one failure, expanded to show the failed orders.pack.v1 run](../../assets/panel/failed-child.png)

Open `orders.pack.v1` and [inspect its history](inspect.md) before requesting a rerun with `failed_only=True`. This option requires the parent's input list to match the child inputs in order.

See the [SDK reference](../reference/python.md) for handles, cancellation and timeout scopes.
