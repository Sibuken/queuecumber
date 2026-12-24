# SPDX-FileCopyrightText: Queuecumber contributors

"""AC-703. The business database installer is independent of the worker."""

from inspect import getmembers, isfunction, signature
from pathlib import Path
from typing import get_type_hints

import pytest
from sqlalchemy import inspect, select
from sqlalchemy.dialects import postgresql
from sqlalchemy.ext.asyncio import AsyncSession

from queuecumber import App, WorkflowContext
from queuecumber.outbox import Outbox, OutboxStart
from queuecumber.postgres import Postgres


@pytest.mark.parametrize("adapter", [Outbox, Postgres])
def test_ac703_adapter_annotations(adapter: type[Outbox | Postgres]) -> None:
    for name, method in getmembers(adapter, isfunction):
        if name.startswith("_") and name != "__init__":
            continue
        signature(method)
        assert "return" in get_type_hints(method)


def test_ac703_business_migration() -> None:
    migration = Path("crates/queuecumber-postgres/sql/outbox.sql")
    ddl = migration.read_text().lower()
    assert ddl.count("create table") == 1
    assert "qc_starts" in ddl
    assert "qc_starts_due" in ddl
    assert "create schema" not in ddl
    assert "schema_migrations" not in ddl


def test_outbox_mapping() -> None:
    assert list(OutboxStart.metadata.tables) == ["qc_starts"]
    assert [col.name for col in inspect(OutboxStart).primary_key] == [
        "namespace",
        "tenant",
        "workflow",
        "request_key",
    ]
    query = (
        select(OutboxStart.request_key)
        .where(
            OutboxStart.tenant == "shop",
            OutboxStart.accepted.is_(None),
            OutboxStart.review.is_(False),
        )
        .order_by(OutboxStart.due)
    )
    sql = str(query.compile(dialect=postgresql.dialect()))
    assert "FROM qc_starts" in sql
    assert "qc_starts.accepted IS NULL" in sql
    assert "ORDER BY qc_starts.due" in sql


def test_outbox_does_not_need_a_journal_engine() -> None:
    app = App("orders")

    @app.workflow(name="order.label.v1")
    async def label(_ctx: WorkflowContext, order: str) -> str:
        return order

    producer = Outbox(app, "orders", "shop")
    data = producer.start_request(label, "A1", idempotency_key="order")
    assert data["namespace"] == "orders"
    assert data["tenant"] == "shop"
    assert data["key"] == "order"
    assert data["input"] == "A1"


async def test_outbox_requires_a_business_transaction() -> None:

    app = App("cloud")

    @app.workflow(name="order.label.v1")
    async def label(_ctx: WorkflowContext, order: str) -> str:
        return order

    producer = Outbox(app, "cloud", "shop")
    async with AsyncSession() as session:
        with pytest.raises(ValueError, match="transaction"):
            await producer.enqueue(session, label, "A1", key="one")
        async with session.begin():
            with pytest.raises(ValueError, match="request key"):
                await producer.enqueue(session, label, "A1", key="")
            denied = Outbox(app, "cloud", "shop", authorize=lambda *_: False)
            with pytest.raises(PermissionError):
                await denied.enqueue(session, label, "A1", key="one")
            with pytest.raises(PermissionError):
                await denied.get(session, label, key="one")
