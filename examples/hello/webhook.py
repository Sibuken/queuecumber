# SPDX-FileCopyrightText: Queuecumber contributors

"""Route a carrier callback using only identifiers supplied by the carrier."""

import asyncio
from typing import TYPE_CHECKING

from examples.application import client
from examples.hello.tracking import Delivered, track

if TYPE_CHECKING:
    from queuecumber import Client


async def accept_webhook(
    sdk: Client,
    shipment: str,
    event_id: str,
    signed_by: str,
) -> int:
    """Call after authenticating the webhook. Acknowledge only after commit."""
    return await sdk.signal_by_workflow_id(
        workflow_id=f"carrier/{shipment}",
        signal_id=event_id,
        value=Delivered(signed_by),
    )


async def main() -> None:
    """Simulate a lost HTTP response followed by a retry after completion."""
    async with client() as sdk:
        handle = await sdk.start(
            track,
            "PKG-17",
            workflow_id="carrier/PKG-17",
            idempotency_key="track-PKG-17",
        )
        seq = await accept_webhook(sdk, "PKG-17", "event-401", "Sam")
        result = await handle.result(timeout=15)
    async with client() as retry:
        repeated = await accept_webhook(retry, "PKG-17", "event-401", "Sam")
        if repeated != seq:
            msg = "The carrier retry did not return the original sequence"
            raise RuntimeError(msg)
    print(result)


if __name__ == "__main__":
    asyncio.run(main())
