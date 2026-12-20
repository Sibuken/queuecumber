"""AC-703. The business database installer is independent of the worker."""

import pytest

from queuecumber.outbox import main
from queuecumber.resources import resource


def test_ac703_sql_is_separate():
    sql = resource("deploy", "application.sql").lower()
    assert sql.count("create table") == 1 and "qc_starts" in sql
    assert "create schema" not in sql


@pytest.mark.parametrize("command", ["migrate", "relay", "status"])
def test_ac703_no_fallback_to_worker(command, monkeypatch, capsys):
    monkeypatch.delenv("QUEUECUMBER_OUTBOX_DSN", raising=False)
    monkeypatch.setenv("QUEUECUMBER_DSN", "postgresql://secret@worker/database")
    assert main([command]) == 1
    error = capsys.readouterr().err
    assert "QUEUECUMBER_OUTBOX_DSN" in error and "secret" not in error
