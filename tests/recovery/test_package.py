# SPDX-FileCopyrightText: Queuecumber contributors

"""Public imports and resources must also work outside the repository root."""

from typing import TYPE_CHECKING

import pytest
from alembic.script import ScriptDirectory

from queuecumber import App, Client, WorkflowContext
from queuecumber.backends.postgresql.migrations import configuration
from queuecumber.registry import load_app
from queuecumber.resources import resource

if TYPE_CHECKING:
    from pathlib import Path

app = App("cloud")


def test_application_registry() -> None:
    assert load_app(__name__ + ":app") is app
    with pytest.raises(TypeError):
        load_app(__name__ + ":Client")
    with pytest.raises(
        ValueError,
        match="QUEUECUMBER_APP must be module:attribute or an example name",
    ):
        load_app("missing-application")


def test_public_api(monkeypatch: pytest.MonkeyPatch, tmp_path: Path) -> None:
    monkeypatch.chdir(tmp_path)
    assert Client.start
    assert WorkflowContext.sleep
    assert "openapi:" in resource("contracts", "openapi.yaml")

    scripts = ScriptDirectory.from_config(configuration())
    assert scripts.get_base() == "0001_journal"
    assert scripts.get_current_head()
