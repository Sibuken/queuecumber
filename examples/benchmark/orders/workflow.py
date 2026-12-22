# SPDX-FileCopyrightText: Queuecumber contributors

"""Worker registration for the Queuecumber path."""

from typing import TYPE_CHECKING

from sqlalchemy.ext.asyncio import AsyncEngine

from examples.application import app
from examples.benchmark.orders.jobs import ShipmentBatch, order_database, process
from queuecumber import ActivityContext, WorkflowContext

if TYPE_CHECKING:
    from collections.abc import AsyncGenerator


@app.lifespan(pool="async_io")
async def database() -> AsyncGenerator[AsyncEngine | None]:
    """Share the pool across activities in this executor."""
    async with order_database() as engine:
        yield engine


@app.activity(name="load.quote.v1", pool="async_io", idempotent=True)
async def fetch_quotes(
    ctx: ActivityContext[AsyncEngine | None],
    batch: ShipmentBatch,
) -> int:
    """Request carrier quotes for a shipment batch."""
    return await process(batch, ctx.resources)


@app.workflow(name="load.orders.v1")
async def fulfill(_ctx: WorkflowContext, batch: ShipmentBatch) -> int:
    """Complete the requested shipment work."""
    return await fetch_quotes(batch)
