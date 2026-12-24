# SPDX-FileCopyrightText: Queuecumber contributors

"""Shared workflow and typed carrier event for the worker and webhook handler."""

from dataclasses import dataclass

from examples.application import app
from queuecumber import WorkflowContext


@dataclass(frozen=True)
class Delivered:
    """Proof of delivery from the carrier."""

    signed_by: str


@app.workflow(name="demo.track.v1", signals=(Delivered,))
async def track(ctx: WorkflowContext, shipment: str) -> str:
    """Wait for proof of delivery without holding a worker slot."""
    proof = await ctx.wait_signal(Delivered, timeout=86400)
    return f"{shipment} signed by {proof.signed_by}"
