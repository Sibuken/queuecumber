# SPDX-FileCopyrightText: Queuecumber contributors

"""The original Prefect flow and its single task."""

import asyncio

from prefect import flow, task
from prefect.cache_policies import NO_CACHE

from examples.from_prefect.job import Receipt, Shipment, quote


@task(cache_policy=NO_CACHE, retries=0)
async def carrier(shipment: Shipment) -> Receipt:
    """Request a carrier price for one shipment."""
    return await quote(shipment)


@flow(name="shipment", retries=0, persist_result=True)
async def shipment_flow(shipment: Shipment) -> Receipt:
    """Return the carrier receipt for a shipment."""
    return await carrier(shipment)


if __name__ == "__main__":
    print(asyncio.run(shipment_flow(Shipment("box-17", 10))).label)
