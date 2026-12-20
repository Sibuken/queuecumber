# SPDX-FileCopyrightText: Queuecumber contributors

"""The migrated workflow. The activity owns all I/O and clock reads."""

import asyncio

from examples.application import app, client
from examples.from_prefect.job import Receipt, Shipment, quote
from queuecumber import WorkflowContext


@app.activity(name="demo.carrier.v1", idempotent=True)
async def carrier(shipment: Shipment) -> Receipt:
    """Request a carrier price for one shipment."""
    return await quote(shipment)


@app.workflow(name="demo.shipment.v1")
async def shipment_flow(_ctx: WorkflowContext, shipment: Shipment) -> Receipt:
    """Return the carrier receipt for a shipment."""
    return await carrier(shipment)


async def main() -> None:
    """Run the example with its configured dependencies."""
    async with client() as sdk:
        run = await sdk.start(
            shipment_flow,
            Shipment("box-17", 10),
            idempotency_key="shipment-box-17",
        )
        print((await run.result(timeout=30)).label)


if __name__ == "__main__":
    asyncio.run(main())
