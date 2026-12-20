# SPDX-FileCopyrightText: Queuecumber contributors

"""Share order types between the API and worker."""

from dataclasses import dataclass


@dataclass(frozen=True)
class Order:
    """Identify an order and the number of items to pack."""

    order_id: str
    units: int
