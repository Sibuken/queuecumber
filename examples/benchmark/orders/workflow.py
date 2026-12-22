# SPDX-FileCopyrightText: Queuecumber contributors

"""Worker registration for the Queuecumber path."""

from dataclasses import dataclass
from typing import TYPE_CHECKING

from examples.application import app
from examples.benchmark.orders.jobs import ShipmentBatch, order_database, process
from queuecumber import ActivityContext, WorkflowContext

if TYPE_CHECKING:
    from collections.abc import AsyncGenerator

    from sqlalchemy.ext.asyncio import AsyncEngine


@dataclass(slots=True)
class Resources:
    """Keep SQLAlchemy imports in the process that owns the pool."""

    engine: AsyncEngine | None


@app.lifespan(pool="async_io")
async def database() -> AsyncGenerator[Resources]:
    """Share the pool across activities in this executor."""
    async with order_database() as engine:
        yield Resources(engine)


@app.activity(name="load.quote.v1", pool="async_io", idempotent=True)
async def fetch_quotes(
    ctx: ActivityContext[Resources],
    batch: ShipmentBatch,
) -> int:
    """Request carrier quotes for a shipment batch."""
    return await process(batch, ctx.resources.engine)


@app.workflow(name="load.orders.v1")
async def fulfill(_ctx: WorkflowContext, batch: ShipmentBatch) -> int:
    """Complete the requested shipment work."""
    return await fetch_quotes(batch)
