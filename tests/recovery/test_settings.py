# SPDX-FileCopyrightText: Queuecumber contributors

"""Role-specific environment settings, defaults and secret handling."""

import json
from typing import TYPE_CHECKING

import pytest
from pydantic import ValidationError
from pydantic_settings import BaseSettings

from queuecumber.cli import Client
from queuecumber.settings import (
    ApplicationSettings,
    ClientSettings,
    ManagementSettings,
    NotificationSettings,
    OutboxSettings,
    WatcherSettings,
    cluster_dsn,
)

if TYPE_CHECKING:
    from pathlib import Path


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
    assert ClientSettings().api == "http://127.0.0.1:8170"
    assert OutboxSettings().outbox_dsn is None
    monkeypatch.setenv("QUEUECUMBER_BUILD", "candidate")
    assert ApplicationSettings().build == "candidate"


def test_named_cluster_and_secrets(monkeypatch: pytest.MonkeyPatch) -> None:
    dsn = "postgresql://tenant:do-not-print@example/db"
    monkeypatch.setenv("TEST_EAST_DSN", dsn)
    monkeypatch.setenv("QUEUECUMBER_PROXY_SECRET", "do-not-print")
    monkeypatch.setenv("QUEUECUMBER_OUTBOX_DSN", dsn)
    monkeypatch.setenv(
        "QUEUECUMBER_CLUSTERS",
        json.dumps(
            {"east": {"dsn_env": "TEST_EAST_DSN", "permissions": ["runs.read"]}},
        ),
    )
    settings = ManagementSettings()
    target = settings.clusters["east"]
    assert target.permissions == ["runs.read"]
    assert cluster_dsn(target.dsn_env).get_secret_value() == dsn
    assert "do-not-print" not in repr(settings)
    assert "do-not-print" not in repr(OutboxSettings())
    monkeypatch.setenv("QUEUECUMBER_CLUSTERS", json.dumps({"east": dsn}))
    with pytest.raises(ValidationError) as error:
        ManagementSettings()
    assert "do-not-print" not in str(error.value)


def test_cli_origin_and_sensitive_settings(
    monkeypatch: pytest.MonkeyPatch,
    tmp_path: Path,
) -> None:
    monkeypatch.setenv("QUEUECUMBER_API", "https://api.example.test")
    monkeypatch.delenv("QUEUECUMBER_ORIGIN", raising=False)
    assert Client().headers["Origin"] == "https://api.example.test"
    monkeypatch.setenv("QUEUECUMBER_ORIGIN", "https://ui.example.test")
    assert Client().headers["Origin"] == "https://ui.example.test"
    monkeypatch.setenv("QC_BUILD", "candidate")
    monkeypatch.setenv("COMPOSE_FILE", str(tmp_path / "custom.yaml"))
    monkeypatch.setenv("WATCH_DSN", "postgresql://ops:do-not-print@example/journal")
    watcher = WatcherSettings()
    assert watcher.compose_file == tmp_path / "custom.yaml"
    assert watcher.build == "candidate"
    assert "do-not-print" not in repr(watcher)
    monkeypatch.setenv(
        "QUEUECUMBER_WEBHOOKS",
        '{"east":{"ops":"https://example/do-not-print"}}',
    )
    notifications = NotificationSettings()
    assert (
        notifications.webhooks["east"]["ops"]
        .get_secret_value()
        .endswith("do-not-print")
    )
    assert "do-not-print" not in repr(notifications)
