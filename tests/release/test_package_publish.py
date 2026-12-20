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
    setup, download, upload = publish["steps"]
    assert setup["uses"].startswith("astral-sh/setup-uv@")
    assert setup["with"]["enable-cache"] is False
    assert download["uses"].startswith("actions/download-artifact@")
    assert download["with"]["name"] == build["steps"][-1]["with"]["name"]
    assert (
        upload["run"]
        == "uv publish --trusted-publishing always dist/*.whl dist/*.tar.gz"
    )


def test_postgres_is_optional():
    import tomllib

    from packaging.requirements import Requirement

    project = tomllib.loads(Path("pyproject.toml").read_text())["project"]

    def names(dependencies):
        return {Requirement(item).name.lower() for item in dependencies}

    backend = {"psycopg", "sqlalchemy", "alembic"}
    assert names(project["dependencies"]).isdisjoint(backend)
    assert backend <= names(project["optional-dependencies"]["postgres"])
