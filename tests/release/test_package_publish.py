# SPDX-FileCopyrightText: Queuecumber contributors

"""Release artifacts and permissions for the Python SDK."""

import tomllib
from pathlib import Path

import pytest
import yaml
from packaging.requirements import Requirement

from tools.check_package import validate_tag


def test_release_tag() -> None:
    version = tomllib.loads(Path("pyproject.toml").read_text())["project"]["version"]
    assert (
        version
        == tomllib.loads(Path("crates/queuecumber/Cargo.toml").read_text())["package"][
            "version"
        ]
    )
    validate_tag(f"v{version}", version)
    for value in (version, f"v{version}.1", f"v{version}-rc1", f"v{version}\n"):
        with pytest.raises(ValueError, match="Expected release tag"):
            validate_tag(value, version)


def test_release_permissions() -> None:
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
    setup, download, upload = publish["steps"]
    assert setup["uses"].startswith("astral-sh/setup-uv@")
    assert setup["with"]["enable-cache"] is False
    assert download["uses"].startswith("actions/download-artifact@")
    assert download["with"]["name"] == build["steps"][-1]["with"]["name"]
    assert (
        upload["run"]
        == "uv publish --trusted-publishing always dist/*.whl dist/*.tar.gz"
    )


def test_postgres_is_optional() -> None:
    project = tomllib.loads(Path("pyproject.toml").read_text())["project"]

    def names(dependencies: list[str]) -> set[str]:
        return {Requirement(item).name.lower() for item in dependencies}

    backend = {"psycopg", "sqlalchemy"}
    base = names(project["dependencies"])
    assert base.isdisjoint(backend | {"alembic"})
    assert "protobuf" in base
    assert names(project["optional-dependencies"]["postgres"]) == backend
