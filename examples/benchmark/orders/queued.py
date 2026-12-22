# SPDX-FileCopyrightText: Queuecumber contributors

"""Run the same shipment function as a single Procrastinate job."""

import asyncio
import sys
from typing import TYPE_CHECKING

import procrastinate

from examples.benchmark.orders.jobs import ShipmentBatch, order_database, process
from queuecumber.settings import JournalSettings

if TYPE_CHECKING:
    from sqlalchemy.ext.asyncio import AsyncEngine

app = procrastinate.App(
    connector=procrastinate.PsycopgConnector(
        conninfo=JournalSettings().dsn.get_secret_value(),
        min_size=1,
        max_size=8,
    ),
)
_engine: AsyncEngine | None = None


@app.task(name="load.orders.v1")
async def fulfill(ids: list[str], delay_ms: int) -> int:
    """Reuse the worker's business connection pool across jobs."""
    return await process(ShipmentBatch(ids, delay_ms), _engine)


async def worker(slots: int) -> None:
    """Own one connection pool per event loop."""
    global _engine  # noqa: PLW0603
    async with app.open_async(), order_database() as engine:
        _engine = engine
        try:
            await app.run_worker_async(concurrency=slots)
        finally:
            _engine = None


if __name__ == "__main__":
    asyncio.run(worker(int(sys.argv[1])))
