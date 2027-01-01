# SPDX-FileCopyrightText: Queuecumber contributors

"""Independent import events and notifications addressed to existing runs."""

from dataclasses import dataclass

from queuecumber import App, WorkflowContext
from queuecumber.expressions import msg, source
from queuecumber.subscriptions import RabbitMQ


@dataclass
class Created:
    """Only the fields needed to identify an external object."""

    installation: str
    object_id: str


app = App("cloud")


@app.workflow(name="imports.v1", signals=(str,))
async def handle(_ctx: WorkflowContext, item: Created) -> str:
    """Prove that a normal executor received the projected dataclass."""
    return item.installation + "/" + item.object_id


@app.workflow(name="other.v1")
async def other(_ctx: WorkflowContext, item: Created) -> str:
    """Use the same input schema under a different workflow name."""
    return item.object_id


events = app.subscription(
    "resources",
    "1",
    RabbitMQ("resource.events"),
    on_invalid="reject",
)
events.when(msg.body["kind"] == "notify").signal(
    str,
    signal_id=msg.body["id"],
    workflow_id="not-running",
    payload="ready",
)
for kind, handler in (("import", handle), ("copy", other)):
    events.when(msg.body["kind"] == kind).start(
        handler,
        event_id=msg.body["id"],
        input={"installation": source.id, "object_id": msg.body["object_id"]},
    )
