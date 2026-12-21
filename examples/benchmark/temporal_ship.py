# SPDX-FileCopyrightText: Queuecumber contributors

"""Temporal workflow and activity mirroring the shared carrier quote job."""

from dataclasses import dataclass
from datetime import timedelta

from temporalio import activity, workflow

TASK_QUEUE = "bench-quotes"


@dataclass(frozen=True)
class Shipment:
    """Input payload kept local to stay inside Temporal's workflow sandbox."""

    order_id: str
    delay_ms: int


@dataclass(frozen=True)
class Receipt:
    """Serialized quote receipt returned by the Temporal activity."""

    label: str
    started_ns: int
    finished_ns: int
    pid: int


@activity.defn(name="demo.carrier.v1")
async def carrier_activity(shipment: Shipment) -> Receipt:
    """Execute the shared carrier quote function inside a Temporal worker."""
    from examples.from_prefect.job import (  # noqa: PLC0415
        Receipt as JobReceipt,
    )
    from examples.from_prefect.job import (  # noqa: PLC0415
        Shipment as JobShipment,
    )
    from examples.from_prefect.job import (  # noqa: PLC0415
        quote,
    )

    receipt = await quote(JobShipment(shipment.order_id, shipment.delay_ms))
    if not isinstance(receipt, JobReceipt):
        msg = "Unexpected receipt type from carrier quote"
        raise TypeError(msg)
    return Receipt(receipt.label, receipt.started_ns, receipt.finished_ns, receipt.pid)


@workflow.defn(name="demo.shipment.v1")
class ShipmentWorkflow:
    """Dispatch a single carrier quote activity and return its receipt."""

    @workflow.run
    async def run(self, shipment: Shipment) -> Receipt:
        """Run the quote activity with a 30-second execution timeout."""
        return await workflow.execute_activity(
            carrier_activity,
            shipment,
            start_to_close_timeout=timedelta(seconds=30),
        )
