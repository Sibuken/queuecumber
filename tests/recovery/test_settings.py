"""Role-specific environment settings, defaults and secret handling."""

import json

import pytest
from pydantic import ValidationError
from pydantic_settings import BaseSettings

from queuecumber.settings import (
    ApplicationSettings,
    ClientSettings,
    ManagementSettings,
    OutboxSettings,
    cluster_dsn,
)


def test_local_defaults_do_not_require_postgres(monkeypatch):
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


def test_named_cluster_and_secrets(monkeypatch):
    secret = "postgresql://tenant:do-not-print@example/db"
    monkeypatch.setenv("TEST_EAST_DSN", secret)
    monkeypatch.setenv("QUEUECUMBER_PROXY_SECRET", "do-not-print")
    monkeypatch.setenv("QUEUECUMBER_OUTBOX_DSN", secret)
    monkeypatch.setenv(
        "QUEUECUMBER_CLUSTERS",
        json.dumps(
            {"east": {"dsn_env": "TEST_EAST_DSN", "permissions": ["runs.read"]}}
        ),
    )
    settings = ManagementSettings()
    target = settings.clusters["east"]
    assert target.permissions == ["runs.read"]
    assert cluster_dsn(target.dsn_env).get_secret_value() == secret
    assert "do-not-print" not in repr(settings)
    assert "do-not-print" not in repr(OutboxSettings())
    monkeypatch.setenv("QUEUECUMBER_CLUSTERS", json.dumps({"east": secret}))
    with pytest.raises(ValidationError) as error:
        ManagementSettings()
    assert "do-not-print" not in str(error.value)


def test_cli_origin_and_sensitive_settings(monkeypatch, tmp_path):
    from queuecumber.cli import Client
    from queuecumber.settings import NotificationSettings, WatcherSettings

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
        "QUEUECUMBER_WEBHOOKS", '{"east":{"ops":"https://example/do-not-print"}}'
    )
    notifications = NotificationSettings()
    assert (
        notifications.webhooks["east"]["ops"]
        .get_secret_value()
        .endswith("do-not-print")
    )
    assert "do-not-print" not in repr(notifications)
