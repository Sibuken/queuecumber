# SPDX-FileCopyrightText: Queuecumber contributors

"""Read outstanding cut requests from two warehouse queues."""

import asyncio

from examples.application import app
from examples.settings import BusinessSettings
from queuecumber import WorkflowContext


async def lengths(warehouse: str, grade: str) -> list[int]:
    """Read the requested lengths for a material grade."""
    import psycopg  # noqa: PLC0415

    async with await psycopg.AsyncConnection.connect(
        BusinessSettings().dsn.get_secret_value(),
        connect_timeout=3,
    ) as db:
        rows = await db.execute(
            """select length_mm from cut_requests
               where warehouse = %s and grade = %s and pending
               order by id limit 50""",
            (warehouse, grade),
        )
        return [row[0] for row in await rows.fetchall()]


@app.activity(name="mill.read.v1", pool="async_io", idempotent=True)
async def read_stock(grade: str) -> list[int]:
    # Concurrency is bounded by the two known warehouses. Each read owns its connection.
    """Fetch the available stock for a grade."""
    async with asyncio.TaskGroup() as group:
        east = group.create_task(lengths("east", grade))
        west = group.create_task(lengths("west", grade))
    return east.result() + west.result()


@app.workflow(name="mill.backlog.v1")
async def backlog(_ctx: WorkflowContext, grade: str) -> list[int]:
    """Read outstanding demand for the requested grade."""
    return await read_stock(grade)
