# Handle a failure without duplicating work

Suppose the warehouse rejects an invalid SKU, returns a temporary error or loses a connection after accepting an order. Put the classification in the activity that understands the provider response.

| Activity outcome | What Queuecumber records | What to do |
| --- | --- | --- |
| `ActivityError("INVALID_SKU")` | Known failure with an application code | Handle `ActivityError` in the workflow or let it fail. |
| `TemporaryFailure` | Retryable `TEMPORARY` | Allow another attempt only when repeating the call is safe. |
| `UnknownEffect` or another unclassified exception | Unknown outcome | Use a provider key for safe retries, a reconciliation handler or operator review. |
| `EffectAbsent` during reconciliation | Confirmed absence of the original effect | The original activity can retry within its remaining budget. Outside reconciliation this exception means unknown. |

## Set a retry budget

This local stand-in simulates one failed read. Run it with a worker, using a fresh application name in your code if `app` is already defined.

```python
from queuecumber import ActivityError, App, RetryPolicy, TemporaryFailure
from queuecumber.diagnostics import attempt_number

app = App("cloud")


@app.activity(
    name="stock.read.v1",
    idempotent=True,
    retry=RetryPolicy(
        max_attempts=4,
        initial_delay_ms=250,
        multiplier=2,
        max_delay_ms=800,
        jitter="full",
    ),
)
async def read_stock(sku: str) -> int:
    if not sku:
        raise ActivityError("INVALID_SKU")
    if attempt_number() == 1:
        raise TemporaryFailure()
    return 12


@app.workflow(name="stock.check.v1")
async def check(sku: str) -> str:
    try:
        quantity = await read_stock(sku)
    except ActivityError as error:
        if error.code == "INVALID_SKU":
            return "correct the SKU"
        raise
    return str(quantity)
```

Four attempts allow three delays. Their upper bounds are 250, 500 and 800 ms. Full jitter chooses a delay from zero through each bound. With `jitter="none"` each delay is the bound itself. Workflow deadlines can cut the budget short. The default `RetryPolicy()` permits one attempt.

## Check the outcome at the right boundary

During replay a recorded failed activity raises `ActivityError` with `.code`. An uncaught exception in workflow code fails the workflow. The client sees `WorkflowFailed` for a closed unsuccessful run. A client `TimeoutError` only ends the wait. Read [run status](../concepts/lifecycle.md) with the original ID. Never turn a lost response from an unsafe write into `TemporaryFailure` without checking [the provider receipt](recovery.md).
