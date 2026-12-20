# SPDX-FileCopyrightText: Queuecumber contributors

"""AC-703. The business database installer is independent of the worker."""

import pytest
from sqlalchemy import inspect, select
from sqlalchemy.dialects import postgresql

from queuecumber.backends.postgresql.migrations.outbox import render
from queuecumber.outbox import OutboxStart, main


def test_ac703_business_migration() -> None:
    ddl = render().lower()
    assert ddl.count("create table") == 1
    assert "qc_starts" in ddl
    assert "qc_starts_due" in ddl
    assert "create schema" not in ddl
    assert "alembic_version" not in ddl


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


@pytest.mark.parametrize("command", ["migrate", "relay", "status"])
def test_ac703_no_fallback_to_worker(
    command: str,
    monkeypatch: pytest.MonkeyPatch,
    capsys: pytest.CaptureFixture[str],
) -> None:
    monkeypatch.delenv("QUEUECUMBER_OUTBOX_DSN", raising=False)
    monkeypatch.setenv("QUEUECUMBER_DSN", "postgresql://secret@worker/database")
    assert main([command]) == 1
    error = capsys.readouterr().err
    assert "QUEUECUMBER_OUTBOX_DSN" in error
    assert "secret" not in error
