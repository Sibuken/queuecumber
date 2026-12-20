# SPDX-FileCopyrightText: Queuecumber contributors

"""Business data shared by the API and the warehouse activity."""

from sqlalchemy import Column, ForeignKey, Integer, MetaData, Table, Text
from sqlalchemy.ext.asyncio import AsyncEngine, create_async_engine

from examples.settings import BusinessSettings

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
    """Open the application database independently of the journal."""
    return create_async_engine(
        BusinessSettings()
        .dsn.get_secret_value()
        .replace("postgresql://", "postgresql+psycopg://"),
    )
