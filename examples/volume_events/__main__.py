# SPDX-FileCopyrightText: Queuecumber contributors

"""Simulate two resizes and a provider retry after a lost acknowledgement."""

import asyncio
from uuid import uuid4

from examples.application import client
from examples.volume_events import VolumeUpdated, resize
from queuecumber import RunChanged


async def main() -> None:
    """Reuse the resource address while keeping the two operations distinct."""
    address = f"volume/{uuid4()}"
    async with client() as sdk:
        await sdk.start(
            resize,
            100,
            workflow_id=address,
            idempotency_key=f"{address}/resize-1",
        )
        # Observe the run when the provider operation begins. Keep this guard
        # on any event produced for that operation, even across a redelivery.
        first = await sdk.get_active_run(workflow_id=address)
        if first is None:
            msg = "No resize is active"
            raise RuntimeError(msg)
        seq = await sdk.signal_by_workflow_id(
            workflow_id=address,
            value=VolumeUpdated(100),
            signal_id="event-1",
            expected_run_id=first.run_id,
        )
        print(f"First resize: {await first.result(timeout=15)} GiB")
        second = await sdk.start(
            resize,
            200,
            workflow_id=address,
            idempotency_key=f"{address}/resize-2",
        )

    # A fresh webhook handler knows only the volume and the provider event.
    async with client() as sender:
        repeated = await sender.signal_by_workflow_id(
            workflow_id=address,
            value=VolumeUpdated(100),
            signal_id="event-1",
        )
        if repeated != seq:
            msg = "The retry lost its original receipt"
            raise RuntimeError(msg)
        print("Retry acknowledged for the first resize")

        # A distinct event has no receipt. Its original guard protects run B.
        try:
            await sender.signal_by_workflow_id(
                workflow_id=address,
                value=VolumeUpdated(100),
                signal_id="event-2",
                expected_run_id=first.run_id,
            )
        except RunChanged:
            print("Late event rejected")
        else:
            msg = "A stale event reached the second resize"
            raise RuntimeError(msg)

        # The provider reports the current capacity. No lookup is needed.
        await sender.signal_by_workflow_id(
            workflow_id=address,
            value=VolumeUpdated(200),
            signal_id="event-3",
        )
        current = await sender.get_run(second.run_id)
        print(f"Second resize: {await current.result(timeout=15)} GiB")


if __name__ == "__main__":
    asyncio.run(main())
