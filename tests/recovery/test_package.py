"""Public imports and resources must also work outside the repository root."""

import pytest

from queuecumber import App, Client, WorkflowContext
from queuecumber.registry import load_app
from queuecumber.resources import resource

app = App("cloud")


def test_application_registry():
    assert load_app(__name__ + ":app") is app
    with pytest.raises(TypeError):
        load_app(__name__ + ":Client")
    with pytest.raises(ValueError):
        load_app("missing-application")


def test_public_api(monkeypatch, tmp_path):
    monkeypatch.chdir(tmp_path)
    assert Client.start and WorkflowContext.sleep
    assert "openapi:" in resource("contracts", "openapi.yaml")
    from alembic.script import ScriptDirectory

    from queuecumber.backends.postgresql.migrations import configuration

    scripts = ScriptDirectory.from_config(configuration())
    assert scripts.get_base() == "0001_journal"
    assert scripts.get_current_head()
