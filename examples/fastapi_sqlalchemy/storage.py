"""Business data shared by the API and the warehouse activity."""

import os

from sqlalchemy import Column, ForeignKey, Integer, MetaData, Table, Text
from sqlalchemy.ext.asyncio import AsyncEngine, create_async_engine

metadata = MetaData()
orders = Table(
    "orders",
    metadata,
    Column("id", Text, primary_key=True),
    Column("units", Integer, nullable=False),
)
packing_slips = Table(
    "packing_slips",
    metadata,
    Column("order_id", ForeignKey(orders.c.id), primary_key=True),
    Column("boxes", Integer, nullable=False),
)


def business_engine() -> AsyncEngine:
    return create_async_engine(
        os.environ["QUEUECUMBER_OUTBOX_DSN"].replace(
            "postgresql://", "postgresql+psycopg://"
        )
    )
