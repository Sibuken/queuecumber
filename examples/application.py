"""Shared registration and client lifecycle for the PostgreSQL examples."""

import os
from collections.abc import AsyncGenerator
from contextlib import asynccontextmanager

from sqlalchemy.ext.asyncio import create_async_engine

from queuecumber import App, Client

app = App("cloud")


@asynccontextmanager
async def client() -> AsyncGenerator[Client]:
    url = os.environ["QUEUECUMBER_DSN"].replace(
        "postgresql://", "postgresql+psycopg://"
    )
    engine = create_async_engine(url)
    try:
        yield Client(app, "cloud", "shop", engine)
    finally:
        await engine.dispose()
