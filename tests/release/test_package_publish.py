# SPDX-FileCopyrightText: Queuecumber contributors

"""Release artifacts and permissions for the SDK and native worker."""

import tomllib
from pathlib import Path
from zipfile import ZipFile, ZipInfo

import pytest
import yaml
from packaging.requirements import Requirement

from tools.check_package import validate_tag, validate_wheel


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
    assert "github.event_name == 'push'" in publish["if"]
    assert "github.ref_type == 'tag'" in publish["if"]
    assert "github.repository == 'Sibuken/queuecumber'" in publish["if"]
    triggers = data[True]
    assert triggers["push"]["tags"] == ["v*.*.*"]
    assert "workflow_dispatch" in triggers
    assert "inputs" not in (triggers["workflow_dispatch"] or {})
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
    assert download["with"]["pattern"] == "python-package-*"
    assert download["with"]["merge-multiple"] is True
    assert build["steps"][-1]["with"]["name"].startswith("python-package-")
    assert upload["run"] == "uv publish --trusted-publishing always dist/*.whl"
    assert release["steps"][-2]["with"] == download["with"]


def test_native_wheels() -> None:
    config = tomllib.loads(Path("pyproject.toml").read_text())
    assert config["build-system"]["build-backend"] == "maturin"
    assert config["tool"]["maturin"]["bindings"] == "bin"
    assert config["tool"]["maturin"]["locked"] is True
    data = yaml.safe_load(Path(".github/workflows/pypi.yml").read_text())
    build = data["jobs"]["build"]
    targets = build["strategy"]["matrix"]["include"]
    assert {row["platform"] for row in targets} == {
        "manylinux_2_28_x86_64",
        "manylinux_2_28_aarch64",
        "macosx_arm64",
    }
    assert build["steps"][-1]["with"]["path"] == "dist/*.whl"
    offline = build["steps"][-2]["with"]
    assert offline["name"].startswith("offline-cp314-")
    assert offline["path"] == "wheelhouse/"


def test_dependabot_automerge_workflow() -> None:
    data = yaml.safe_load(
        Path(".github/workflows/dependabot-automerge.yml").read_text()
    )
    assert data["permissions"] == {"contents": "write", "pull-requests": "write"}
    assert data[True]["pull_request_target"]["types"] == [
        "opened",
        "synchronize",
        "reopened",
    ]
    job = data["jobs"]["automerge"]
    assert "github.event.pull_request.user.login == 'dependabot[bot]'" in job["if"]
    steps = job["steps"]
    assert all(
        not str(step.get("uses", "")).startswith("actions/checkout")
        for step in steps
    )
    assert steps[0]["uses"].startswith("dependabot/fetch-metadata@v3")
    run = steps[-1]["run"]
    assert "version-update:semver-patch" in steps[-1]["if"]
    assert "version-update:semver-minor" in steps[-1]["if"]
    assert "gh pr review --approve" in run
    assert "gh pr merge --auto --squash" in run


@pytest.mark.parametrize("tag", ["any", "linux_x86_64", "manylinux_2_28_aarch64"])
def test_reject_incompatible_wheel(tmp_path: Path, tag: str) -> None:
    wheel = tmp_path / f"queuecumber-1.0.0-py3-none-{tag}.whl"
    with pytest.raises(ValueError, match="Unexpected wheel"):
        validate_wheel(wheel, "1.0.0", "manylinux_2_28_x86_64")


def test_require_executable_worker(tmp_path: Path) -> None:
    wheel = tmp_path / "queuecumber-1.0.0-py3-none-manylinux_2_28_x86_64.whl"
    cli = ZipInfo("queuecumber-1.0.0.data/scripts/queuecumber")
    cli.external_attr = 0o644 << 16
    with ZipFile(wheel, "w") as archive:
        archive.writestr("queuecumber-1.0.0.dist-info/licenses/LICENSE", "")
        archive.writestr(cli, "worker")
    with pytest.raises(ValueError, match="not executable"):
        validate_wheel(wheel, "1.0.0", "manylinux_2_28_x86_64")


def test_postgres_is_optional() -> None:
    project = tomllib.loads(Path("pyproject.toml").read_text())["project"]

    def names(dependencies: list[str]) -> set[str]:
        return {Requirement(item).name.lower() for item in dependencies}

    backend = {"psycopg", "sqlalchemy"}
    base = names(project["dependencies"])
    assert base.isdisjoint(backend | {"alembic"})
    assert "protobuf" in base
    assert names(project["optional-dependencies"]["postgres"]) == backend


def test_postgres_sqlalchemy_versions() -> None:
    project = tomllib.loads(Path("pyproject.toml").read_text())["project"]
    requirements = map(Requirement, project["optional-dependencies"]["postgres"])
    sqlalchemy = next(req for req in requirements if req.name == "sqlalchemy")
    assert sqlalchemy.extras == {"asyncio"}
    for version in ("2.0.44", "2.0.55", "2.1.0", "2.1.10"):
        assert version in sqlalchemy.specifier
    for version in ("1.4.54", "2.0.43", "2.2.0", "3.0.0"):
        assert version not in sqlalchemy.specifier
