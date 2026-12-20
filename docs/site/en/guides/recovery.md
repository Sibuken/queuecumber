# Decide whether to retry

The [tutorial](../tutorial/first-workflow.md) computes a label. Now suppose the activity sends it to a printer. The printer accepts the job, but the worker stops before it can record the receipt. A second print might waste a shipping label or send the order twice.

## Classify the operation

| Evidence | Decision |
| --- | --- |
| The request could not leave the worker | The call can be issued again. |
| The provider recognises a stable effect key | Reuse that key and retrieve the original receipt. |
| A lookup confirms the label already exists | Record the verified result through the review process. |
| The outcome is still uncertain | Keep the run in `NEEDS_REVIEW` and investigate. |

## Retry a read

In this fragment `app` is your registry and `warehouse` is an asynchronous client provided by your application. A timeout while reading status does not change the order.

```python
from queuecumber import RetryPolicy, TemporaryFailure


@app.activity(
    name="orders.lookup.v1",
    idempotent=True,
    retry=RetryPolicy(max_attempts=3, initial_delay_ms=500),
    attempt_timeout=10,
)
async def lookup(order: str) -> str:
    try:
        return await warehouse.read_status(order)
    except TimeoutError as exc:
        raise TemporaryFailure() from exc
```

Three attempts include the initial call. A retry delay frees the executor. A retry policy cannot make an unsafe write safe.

## Protect a write

Accept `ctx: ActivityContext` as the first activity parameter. Send `ctx.effect_id` to a provider that actually enforces idempotency. Attempt IDs change when work is retried. The logical effect key must remain stable.

For operations with a lookup API, register a reconciliation handler. See `examples/snapshot/__init__.py` for a complete example using `EffectAbsent` and `UnknownEffect`. Before making a manual decision, [inspect the attempt](inspect.md), verify the resource with the provider and record the reason. A lease timeout alone tells you nothing about whether the printer accepted the job.

After restoring the database, [reconcile external operations](restore.md) before resuming work.
