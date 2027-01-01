# SPDX-FileCopyrightText: Queuecumber contributors

"""Independent control workflows and long-lived signal recipients."""

import os
from dataclasses import dataclass

from queuecumber import App, WorkflowContext

app = App("cloud")


@dataclass
class Update:
    """An observation accepted by an open workflow."""

    value: str


@dataclass
class Close:
    """Keep the recipients open across the entire sample."""

    done: bool


@app.workflow(name="probe")
async def probe(ctx: WorkflowContext, key: str) -> str:
    """Finish an ordinary workflow with no source dependencies."""
    del ctx
    return key


@app.workflow(name="inbox", signals=(Update, Close))
async def inbox(ctx: WorkflowContext, key: str) -> str:
    """Keep receiving persistent updates until the closing signal."""
    await ctx.wait_signal(Close)
    return key


def install(count: int) -> None:
    """Allow running the control case with the original SDK."""
    if not count:
        return
    from queuecumber.expressions import msg, source  # noqa: PLC0415
    from queuecumber.subscriptions import RabbitMQ  # noqa: PLC0415

    for index in range(count):
        name = f"q{index:03}"
        events = app.subscription(name, "1", RabbitMQ(name), on_invalid="reject")
        events.when(msg.body["match"] == True).signal(  # noqa: E712
            Update,
            signal_id=msg.body["id"],
            workflow_id=source.id,
            payload={"value": msg.body["value"]},
        )


install(int(os.getenv("QC_DEFINITIONS", "0")))
