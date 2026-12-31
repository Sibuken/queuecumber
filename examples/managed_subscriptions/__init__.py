# SPDX-FileCopyrightText: Queuecumber contributors

"""Wait for a disk to become available in one of two independent regions."""

from dataclasses import dataclass

from queuecumber import App, WorkflowContext
from queuecumber.expressions import coalesce, concat, if_else, msg, parse_json, source
from queuecumber.subscriptions import RabbitMQ


@dataclass
class DiskReady:
    """The provider-independent signal stored in the workflow journal."""

    disk: str
    state: str


app = App("cloud")


@app.workflow(name="disks.attach", signals=(DiskReady,))
async def attach(ctx: WorkflowContext, disk: str) -> str:
    """Wait for the provider's confirmation before attaching a disk."""
    update = await ctx.wait_signal(DiskReady)
    if update.disk != disk or update.state != "ready":
        message = "unexpected disk confirmation"
        raise ValueError(message)
    return f"{disk} attached"


events = app.subscription(
    "disks",
    "1",
    RabbitMQ("disk.events"),
    on_invalid="reject",
)

# East sends a JSON object. West wraps the event in a JSON string.
event = if_else(msg.body["message"].exists(), parse_json(msg.body["message"]), msg.body)
disk_id = coalesce(event["disk"], event["volume"])
events.when(event["type"] == "disk.ready").signal(
    DiskReady,
    workflow_id=concat("disk/", source.id, "/", disk_id),
    expected_run_id=event["operation"],
    signal_id=event["event_id"],
    payload={"disk": disk_id, "state": event["state"].lower()},
)
