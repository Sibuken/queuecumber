# SPDX-FileCopyrightText: Queuecumber contributors

"""A trusted application with two incoming message formats."""

from dataclasses import dataclass

from queuecumber import App, WorkflowContext
from queuecumber.expressions import coalesce, concat, if_else, msg, parse_json, source
from queuecumber.subscriptions import RabbitMQ


@dataclass
class Ready:
    """A normalized status update."""

    resource_id: str
    state: str


app = App("cloud")


@app.workflow(name="resources.wait.v1", signals=(Ready,))
async def wait_ready(ctx: WorkflowContext, resource_id: str) -> str:
    """Wait for the declared status update."""
    event = await ctx.wait_signal(Ready)
    if event.resource_id != resource_id:
        message = "unexpected resource"
        raise ValueError(message)
    return event.state


events = app.subscription(
    name="resources",
    version="1",
    source=RabbitMQ(queue="resource.events", codec="json", prefetch=8),
    on_invalid="reject",
)

e = if_else(msg.body["message"].exists(), parse_json(msg.body["message"]), msg.body)
kind = coalesce(e["type"], e["kind"])
rid = coalesce(e["resource"]["id"], e["data"]["key"])
state = coalesce(e["resource"]["state"], e["data"]["state"]).lower()
eid = coalesce(e["event_id"], e["id"])

events.when(kind == "resource.ready").signal(
    Ready,
    signal_id=eid,
    workflow_id=concat("resource/", source.id, "/", rid),
    expected_run_id=e["expected_run_id"],
    payload={"resource_id": rid, "state": state},
)
events.when(kind == "resource.direct").signal(
    Ready,
    signal_id=eid,
    run_id=e["run_id"],
    payload={"resource_id": rid, "state": state},
)
