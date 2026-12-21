# SPDX-FileCopyrightText: Queuecumber contributors

"""Public imports and resources must also work outside the repository root."""

from importlib.util import find_spec
from typing import TYPE_CHECKING

import pytest

from queuecumber import App, Client, WorkflowContext
from queuecumber._runtime.registry import load_app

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

    assert find_spec("queuecumber._runtime.migrations") is None
