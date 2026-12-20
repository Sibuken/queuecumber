"""Shared registration and client lifecycle for the PostgreSQL examples."""

from collections.abc import AsyncGenerator
from contextlib import asynccontextmanager

from sqlalchemy.ext.asyncio import create_async_engine

from queuecumber import App, Client
from queuecumber.backends.postgresql import PostgreSQLBackend
from queuecumber.settings import JournalSettings

app = App("cloud")


@asynccontextmanager
async def client() -> AsyncGenerator[Client]:
    url = (
        JournalSettings()
        .dsn.get_secret_value()
        .replace("postgresql://", "postgresql+psycopg://")
    )
    engine = create_async_engine(url)
    try:
        yield Client(app, "cloud", "shop", backend=PostgreSQLBackend(engine))
    finally:
        await engine.dispose()
