"""AC-703. The business database installer is independent of the worker."""

import pytest

from queuecumber.outbox import main


def test_ac703_business_migration():
    from queuecumber.backends.postgresql.migrations.outbox import render

    ddl = render().lower()
    assert ddl.count("create table") == 1 and "qc_starts" in ddl
    assert "qc_starts_due" in ddl
    assert "create schema" not in ddl and "alembic_version" not in ddl


@pytest.mark.parametrize("command", ["migrate", "relay", "status"])
def test_ac703_no_fallback_to_worker(command, monkeypatch, capsys):
    monkeypatch.delenv("QUEUECUMBER_OUTBOX_DSN", raising=False)
    monkeypatch.setenv("QUEUECUMBER_DSN", "postgresql://secret@worker/database")
    assert main([command]) == 1
    error = capsys.readouterr().err
    assert "QUEUECUMBER_OUTBOX_DSN" in error and "secret" not in error
