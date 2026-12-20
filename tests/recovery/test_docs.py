"""Both editions present the same executable workflow and shell commands."""

import re
from pathlib import Path

import pytest


@pytest.mark.parametrize("language", ["en", "ru"])
def test_first_workflow(language):
    page = Path("docs/site", language, "tutorial/first-workflow.md").read_text()
    (snippet,) = re.findall(r"```python\n(.*?)\n```", page, re.S)
    assert snippet in Path("examples/labels.py").read_text()
    assert "READY / BOX-17" in page


def test_code_parity():
    root = Path("docs/site")
    for path in (root / "en").rglob("*.md"):

        def blocks(file):
            return re.findall(r"```.*?```", file.read_text(), re.S)

        assert blocks(path) == blocks(root / "ru" / path.relative_to(root / "en"))
