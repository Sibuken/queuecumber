# SPDX-FileCopyrightText: Queuecumber contributors

"""Small deterministic catalog for the shared backend scenarios."""

from queuecumber import App, WorkflowContext
from queuecumber.expressions import msg
from queuecumber.subscriptions import RabbitMQ

app = App("cloud")


@app.workflow(name="echo", signals=(str,))
async def echo(value: str) -> str:
    """Return the input without calling an external provider."""
    return value


@app.workflow(name="pause")
async def pause(ctx: WorkflowContext, value: str) -> str:
    """Pause on a durable timer."""
    await ctx.sleep(seconds=60)
    return value


@app.activity(name="external")
async def external(_value: str) -> str:
    """Simulate an external write."""
    msg = "the review scenario supplies an uncertain outcome"
    raise AssertionError(msg)


@app.workflow(name="review")
async def review(value: str) -> str:
    """Generate an uncertain outcome for operator review."""
    return await external(value)


@app.workflow(name="limited", concurrency_key=lambda value: value, concurrency_limit=1)
async def limited(value: str) -> str:
    """Exercise a rate-limited activity."""
    return value


events = app.subscription("resources", "1", RabbitMQ("contract.events"))
events.when(msg.body["kind"] == "new").start(
    echo,
    event_id=msg.body["id"],
    input=msg.body["value"],
)
events.when(msg.body["kind"] == "update").signal(
    str,
    run_id=msg.body["run"],
    signal_id=msg.body["id"],
    payload=msg.body["value"],
)
