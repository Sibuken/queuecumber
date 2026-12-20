# SPDX-FileCopyrightText: Queuecumber contributors

"""Register the packing workflow for the API and worker."""

from queuecumber import WorkflowContext

from .activities import app, box_count
from .models import Order


@app.workflow(name="dispatch.pack.v1")
async def pack(ctx: WorkflowContext, order: Order) -> int:
    """Wait for the station before calculating box requirements."""
    await ctx.sleep(seconds=2)
    return await box_count(order)
