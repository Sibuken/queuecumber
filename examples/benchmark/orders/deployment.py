# SPDX-FileCopyrightText: Queuecumber contributors

"""The Process worker imports this flow in each fresh subprocess."""

from prefect import flow, task
from prefect.cache_policies import NO_CACHE

from examples.benchmark.orders.jobs import ShipmentBatch, order_database, process


@task(cache_policy=NO_CACHE, retries=0)
async def fetch_quotes(batch: ShipmentBatch) -> int:
    """Request carrier quotes for a shipment batch."""
    async with order_database() as engine:
        return await process(batch, engine)


@flow(name="load-orders", retries=0, persist_result=False)
async def order_flow(batch: ShipmentBatch) -> int:
    """Run a shipment batch in a Prefect process."""
    return await fetch_quotes(batch)
