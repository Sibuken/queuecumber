# SPDX-FileCopyrightText: Queuecumber contributors

"""A mixed reader with one delayed signal and independent event starts."""

from datetime import timedelta

from queuecumber import App, WorkflowContext
from queuecumber.expressions import msg
from queuecumber.subscriptions import RabbitMQ, Subscription

app = App("cloud")


@app.workflow(name="guarded", lock_key=lambda item: item, signals=(str,))
async def guarded(_ctx: WorkflowContext, item: str) -> str:
    """Hold the resource until an executor becomes available."""
    return item


@app.workflow(name="numbers")
async def numbers(_ctx: WorkflowContext, item: float) -> float:
    """Require the type promised by the event schema after JSONB storage."""
    return item


def define(version: str, concurrency: int) -> Subscription:
    """Use identical rules for ordered and independent deliveries."""
    plan = app.subscription(
        "resources",
        version,
        RabbitMQ("resource.events"),
        concurrency=concurrency,
        on_invalid="reject",
        on_conflict="reject",
    )
    plan.when(msg.body["kind"] == "notify").signal(
        str,
        workflow_id="missing",
        signal_id=msg.body["id"],
        payload="ready",
    )
    plan.when(msg.body["kind"] == "lock").start(
        guarded,
        event_id=msg.body["id"],
        input=msg.body["value"],
    )
    plan.when(msg.body["kind"] == "scale").start(
        numbers,
        event_id=msg.body["id"],
        input=msg.body["value"],
        deduplication_ttl=timedelta(days=1),
    )
    return plan


events = define("1", 4)
ordered = define("2", 1)
