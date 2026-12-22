# SPDX-FileCopyrightText: Queuecumber contributors

"""Shared registration and client lifecycle for the PostgreSQL examples."""

from contextlib import asynccontextmanager
from typing import TYPE_CHECKING

from sqlalchemy.ext.asyncio import create_async_engine

from queuecumber import App, Client
from queuecumber.settings import JournalSettings

if TYPE_CHECKING:
    from collections.abc import AsyncGenerator

app = App("cloud")


@asynccontextmanager
async def client() -> AsyncGenerator[Client]:
    """Create a scoped client for the example application."""
    url = (
        JournalSettings()
        .dsn.get_secret_value()
        .replace("postgresql://", "postgresql+psycopg://")
    )
    engine = create_async_engine(url)
    try:
        scoped = Client(app, "cloud", "shop", engine)
        try:
            yield scoped
        finally:
            await scoped.aclose()
    finally:
        await engine.dispose()
