# Reverse a payment and a reservation with a saga

A warehouse has reserved stock and a payment has succeeded. The carrier explicitly rejects the delivery. Refund the payment first, then release the reservation. Each step is a new transaction in the system that owns the effect.

![Reserve, charge, receive rejection, refund and release](../../assets/flows/saga-en.svg)

## Register a reversal after each confirmed operation

These handlers simulate receipts with strings. With a real provider, send a stable operation key and implement a lookup for uncertain outcomes. Only mark an activity idempotent when the provider enforces it or the operation is safe to repeat.

```python
from queuecumber import ActivityError, App, OnFailure, WorkflowContext

app = App("cloud")


@app.activity(name="shop.reserve.v1", idempotent=True)
async def reserve(order: str) -> str:
    return "hold-" + order


@app.activity(name="shop.charge.v1", idempotent=True)
async def charge(order: str) -> str:
    return "payment-" + order


@app.activity(name="shop.refund.v1", idempotent=True)
async def refund(payment: str) -> str:
    if payment == "payment-review":
        raise ActivityError("REFUND_REJECTED")
    return "refunded-" + payment


@app.activity(name="shop.release.v1", idempotent=True)
async def release(hold: str) -> str:
    return "released-" + hold


@app.activity(name="shop.ship.v1", idempotent=True)
async def ship(order: str) -> str:
    if order != "accepted":
        raise ActivityError("NO_ROUTE")
    return "shipped"


@app.workflow(name="shop.checkout.v1")
async def checkout(ctx: WorkflowContext, order: str) -> str:
    hold = await reserve(order)
    ctx.defer(release, hold)
    payment = await charge(order)
    ctx.defer(refund, payment, on_failure=OnFailure.STOP)
    return await ship(order)
```

| Input | Expected result |
| --- | --- |
| `accepted` | The run succeeds. Pending reversals are dismissed. |
| `rejected` | The uncaught shipping failure starts compensation. Refund runs before release, and the original run fails. |
| `review` | The refund fails. `CompensationStopped` puts the run in `NEEDS_REVIEW` before release. |

Use `OnFailure.CONTINUE` only when it is safe to continue after a known failure. A business rejection that you catch and return as a normal result needs `await ctx.compensate()` before returning if you want to undo the earlier steps. A lost carrier reply needs [reconciliation](recovery.md) first.

## Resume a stopped compensation

Locate the failed compensation step and current revision in [history](inspect.md). Confirm the provider did not already issue the refund, fix the failure and use a privileged client. The simulated `review` handler always fails until you change its behavior.

```python
async def resume_refund(client, run_id, step, revision, decision_id):
    return await client.resume(
        run_id,
        step=step,
        revision=revision,
        reason="Refund provider confirmed no transfer",
        decision=decision_id,
    )
```

Supply a fresh decision UUID as a string and record it with the operator's evidence. After a lost response, read the latest history before acting again. `resume` retries the stopped step. An unknown external result follows the separate review procedure.

If cancellation or deadline expiry occurs during review, `resume` still authorizes a retry of that step. The retry uses the activity's attempt timeout. Once the step succeeds and the remaining children finish, the run ends as `CANCELLED` or `TIMED_OUT`. The workflow does not restart.
