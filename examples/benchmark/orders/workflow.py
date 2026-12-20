# SPDX-FileCopyrightText: Queuecumber contributors

"""Worker registration for the Queuecumber path."""

from examples.application import app
from examples.benchmark.orders.jobs import ShipmentBatch, process
from queuecumber import WorkflowContext


@app.activity(name="load.quote.v1", pool="async_io", idempotent=True)
async def fetch_quotes(batch: ShipmentBatch) -> int:
    """Request carrier quotes for a shipment batch."""
    return await process(batch)


@app.workflow(name="load.orders.v1")
async def fulfill(_ctx: WorkflowContext, batch: ShipmentBatch) -> int:
    """Complete the requested shipment work."""
    return await fetch_quotes(batch)
