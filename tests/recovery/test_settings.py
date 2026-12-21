# SPDX-FileCopyrightText: Queuecumber contributors

"""Role-specific environment settings, defaults and secret handling."""

import pytest
from pydantic import ValidationError
from pydantic_settings import BaseSettings

from queuecumber.settings import (
    ApplicationSettings,
    JournalSettings,
    cluster_dsn,
)


def test_local_defaults_do_not_require_postgres(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    assert issubclass(ApplicationSettings, BaseSettings)
    for name in ("APP", "BUILD", "API", "ORIGIN", "DSN", "OUTBOX_DSN"):
        monkeypatch.delenv(f"QUEUECUMBER_{name}", raising=False)
    monkeypatch.setenv("QUEUECUMBER_CLUSTERS", "invalid in a different process")
    monkeypatch.setenv("queuecumber_build", "wrong-case")
    assert ApplicationSettings().build == "001"
    assert ApplicationSettings().app == "snapshot"
    with pytest.raises(ValidationError):
        JournalSettings()
    monkeypatch.setenv("QUEUECUMBER_BUILD", "candidate")
    assert ApplicationSettings().build == "candidate"


def test_named_cluster_and_secrets(monkeypatch: pytest.MonkeyPatch) -> None:
    dsn = "postgresql://tenant:do-not-print@example/db"
    monkeypatch.setenv("TEST_EAST_DSN", dsn)
    monkeypatch.setenv("QUEUECUMBER_DSN", dsn)
    secret = cluster_dsn("TEST_EAST_DSN")
    assert secret.get_secret_value() == dsn
    assert "do-not-print" not in repr(secret)
    assert "do-not-print" not in repr(JournalSettings())
