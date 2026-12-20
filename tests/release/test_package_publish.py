"""Release artifacts and permissions for the Python SDK."""

from pathlib import Path

import pytest
import yaml

from tools.check_package import validate_tag


def test_release_tag():
    validate_tag("v0.1.0", "0.1.0")
    for value in ("0.1.0", "v0.2.0", "v0.1.0-rc1", "v0.1.0\n"):
        with pytest.raises(ValueError):
            validate_tag(value, "0.1.0")


def test_release_permissions():
    data = yaml.safe_load(Path(".github/workflows/pypi.yml").read_text())
    assert data["permissions"] == {"contents": "read"}
    build = data["jobs"]["build"]
    assert build.get("permissions", {}).get("id-token") is None
    publish = data["jobs"]["publish"]
    assert publish["permissions"] == {"id-token": "write"}
    assert "github.event_name == 'workflow_dispatch'" in publish["if"]
    assert "inputs.version != ''" in publish["if"]
    assert "github.ref == 'refs/heads/master'" in publish["if"]
    release = data["jobs"]["release"]
    assert release["needs"] == "publish"
    assert release["permissions"] == {"contents": "write"}
    assert "gh release create" in release["steps"][-1]["run"]
    assert publish["environment"]["name"] == "pypi"
    assert publish["needs"] == "build"
    assert [step["uses"].split("@")[0] for step in publish["steps"]] == [
        "actions/download-artifact",
        "pypa/gh-action-pypi-publish",
    ]
