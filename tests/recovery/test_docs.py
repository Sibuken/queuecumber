# SPDX-FileCopyrightText: Queuecumber contributors

"""Both editions present the same executable workflow and shell commands."""

import re
from pathlib import Path

import pytest


@pytest.mark.parametrize("language", ["en", "ru"])
def test_first_workflow(language: str) -> None:
    page = Path("docs/site", language, "tutorial/first-workflow.md").read_text()
    (snippet,) = re.findall(r"```python\n(.*?)\n```", page, re.DOTALL)
    assert snippet in Path("examples/labels.py").read_text()
    assert "READY / BOX-17" in page


def test_code_parity() -> None:
    root = Path("docs/site")
    for path in (root / "en").rglob("*.md"):

        def blocks(file: Path) -> list[str]:
            return re.findall(r"```.*?```", file.read_text(), re.DOTALL)

        assert blocks(path) == blocks(root / "ru" / path.relative_to(root / "en"))


@pytest.mark.parametrize("language", ["en", "ru"])
def test_ac704_restore_guide(language: str) -> None:
    root = Path("docs/site", language)
    page = (root / "guides/restore.md").read_text()
    runbook = Path("docs/runbooks/restore.md").read_text()
    (sql,) = re.findall(r"```sql\n(.*?)\n```", runbook, re.DOTALL)
    assert sql in page
    assert "make test-restore" in page
    assert "make test-pitr" in page
    assert "guides/restore.md" in (root / "index.md").read_text()
    for guide in ("deploy", "recovery"):
        assert "(restore.md)" in (root / f"guides/{guide}.md").read_text()
