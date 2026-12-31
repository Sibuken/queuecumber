# SPDX-FileCopyrightText: Queuecumber contributors

"""Wait for a Nova create notification from a specific OpenStack installation."""

from dataclasses import dataclass

from queuecumber import App, WorkflowContext
from queuecumber.expressions import (
    Expr,
    concat,
    if_else,
    msg,
    parse_json,
    require,
    required_text,
    source,
)
from queuecumber.subscriptions import RabbitMQ

app = App("cloud")
QUEUE = "qc.vm-created"
WORKFLOW = "nova.wait-for-create"


@dataclass(frozen=True)
class Creation:
    """The operation that the application started before asking Nova to build a VM."""

    installation_id: str
    instance_id: str
    project_id: str

    @property
    def address(self) -> str:
        """Use one address for the lifetime of this VM."""
        return f"vm/{self.installation_id}/{self.instance_id}"


@dataclass(frozen=True)
class InstanceCreated:
    """Only these four fields are delivered to the workflow."""

    installation_id: str
    instance_id: str
    project_id: str
    state: str


@app.workflow(name=WORKFLOW, signals=(InstanceCreated,))
async def wait_for_create(ctx: WorkflowContext, request: Creation) -> str:
    """Reject an event for another installation, VM or project."""
    created = await ctx.wait_signal(InstanceCreated, timeout=300)
    if (
        created.installation_id != request.installation_id
        or created.instance_id != request.instance_id
        or created.project_id != request.project_id
    ):
        message = "Nova confirmation does not match the requested VM"
        raise ValueError(message)
    return created.state


def nonempty(value: Expr) -> Expr:
    """Reject missing or empty values. The target and signal schema enforce strings."""
    return require(value, check=value != "")


events = app.subscription("nova-create", "1", RabbitMQ(QUEUE), on_invalid="reject")

# Both keys contain literal dots. A partial envelope must fail, even if it
# also has fields that look like an unwrapped notification.
wrapped = msg.body["oslo.version"].exists() | msg.body["oslo.message"].exists()
event = if_else(
    wrapped,
    parse_json(
        require(msg.body["oslo.message"], check=msg.body["oslo.version"] == "2.0"),
    ),
    msg.body,
)
kind = required_text(event["event_type"])
payload = event["payload"]


def route(
    event_type: str,
    data: Expr,
    vm_key: str,
    *,
    compatible: Expr | None = None,
) -> None:
    """Register one mapping. Only the matching rule evaluates its payload."""
    instance = nonempty(data[vm_key])
    fields: dict | Expr = {
        "installation_id": source.id,
        "instance_id": instance,
        "project_id": nonempty(data["tenant_id"]),
        "state": nonempty(data["state"]),
    }
    # Check compatibility once, inside the projection. A false filter would
    # ACK an unsupported version instead of sending it to the DLQ.
    if compatible is not None:
        fields = require(fields, check=compatible)
    events.when(kind == event_type).signal(
        InstanceCreated,
        workflow_id=concat("vm/", source.id, "/", instance),
        signal_id=require(event["message_id"]),
        payload=fields,
    )


route("compute.instance.create.end", payload, "instance_id")
route(
    "instance.create.end",
    payload["nova_object.data"],
    "uuid",
    compatible=payload["nova_object.version"].version_matches("1.x"),
)
