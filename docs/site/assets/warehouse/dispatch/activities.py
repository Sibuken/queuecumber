# SPDX-FileCopyrightText: Queuecumber contributors

"""Compute packing requirements."""

from queuecumber import App

from .models import Order  # noqa: TC001 - Registration resolves the annotation.

app = App("cloud")


@app.activity(name="dispatch.boxes.v1", idempotent=True)
def box_count(order: Order) -> int:
    """Round up to the number of ten-item boxes."""
    return (order.units + 9) // 10
