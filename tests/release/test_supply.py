"""AC-705. Scanner result for an indirect dependency."""

import pytest

from tools.supply import gate, inventory, scan_images


def test_ac705_external_services_are_inventory_only():
    rows = inventory()
    containers = {
        row["name"]: row["version"] for row in rows if row["source"] == "container"
    }
    assert containers.pop("postgres:15").startswith("sha256:")
    assert containers.pop("edoburu/pgbouncer").startswith("sha256:")
    assert {name.split(":")[0] for name in containers} == {"rust", "python"}
    assert set(scan_images(rows)) == {
        "qc:check",
        *(f"{name}@{digest}" for name, digest in containers.items()),
    }


def test_ac705():
    component = next(v for v in inventory() if v["name"] == "referencing")
    report = {
        "Results": [
            {
                "Vulnerabilities": [
                    dict(
                        PkgName=component["name"],
                        InstalledVersion=component["version"],
                        Severity="CRITICAL",
                        FixedVersion="9.0.0",
                        VulnerabilityID="TEST-001",
                    )
                ]
            }
        ]
    }
    with pytest.raises(ValueError, match=r"referencing.*9.0.0"):
        gate(report)
    gate({"Results": [{"Target": "updated", "Vulnerabilities": []}]})
    with pytest.raises(ValueError):
        gate({})


def test_ac702_guard():
    from queuecumber.watcher import validate

    with pytest.raises(ValueError):
        validate(0, None)
    with pytest.raises(ValueError):
        validate(0, "other")
    validate(1, None)
    validate(0, "compose")
    validate(0, "keda")


def test_ac702_compose_file_belongs_to_operator(tmp_path, monkeypatch):
    from unittest.mock import Mock

    import queuecumber.watcher as watcher

    deployment = tmp_path / "custom-worker.yaml"
    deployment.write_text("services:\n  worker: {image: sample}\n")
    monkeypatch.setenv("QC_BUILD", "candidate")
    monkeypatch.chdir(tmp_path.parent)
    db = Mock(autocommit=True)
    db.execute.return_value.fetchone.return_value = (1, "detected")
    ps, up = Mock(return_value=b""), Mock()
    monkeypatch.setattr(watcher.subprocess, "check_output", ps)
    monkeypatch.setattr(watcher.subprocess, "run", up)
    args = (db, "orders-a", "worker", "candidate")
    with pytest.raises(FileNotFoundError):
        watcher.watch(*args, compose_file=tmp_path / "absent.yaml", once=True)
    with pytest.raises(ValueError):
        watcher.watch(
            db, "orders-a", "db", "candidate", compose_file=deployment, once=True
        )
    assert not db.execute.called and not ps.called and not up.called
    assert watcher.watch(*args, compose_file=deployment, once=True) == "detected"
    prefix = ["docker", "compose", "-p", "orders-a", "-f", str(deployment.resolve())]
    assert ps.call_args.args[0] == [
        *prefix,
        "ps",
        "--status",
        "running",
        "-q",
        "worker",
    ]
    assert up.call_args.args[0] == [
        *prefix,
        "up",
        "--no-recreate",
        "--no-deps",
        "-d",
        "worker",
    ]


def test_ac705_compatible_versions():
    from tools.supply import check_requirements

    requirements = ["PyYAML~=6.0.5", "psycopg[binary]~=3.3.10", "protoc-wheel-0~=30.2"]
    locked = {"pyyaml": "6.0.7", "psycopg": "3.3.11", "protoc-wheel-0": "30.4"}
    check_requirements(requirements, locked)
    for wrong in ("3.3.9", "3.4.0", "4.0.0"):
        with pytest.raises(ValueError, match="psycopg"):
            check_requirements(requirements, {**locked, "psycopg": wrong})
    with pytest.raises(ValueError, match="PyYAML"):
        check_requirements(requirements, {})


def test_ui_compiler_and_openapi_generator_have_compatible_typescript():
    rows = inventory()
    versions = {
        row["version"]
        for row in rows
        if row["source"] == "npm/ui" and row["name"] == "typescript"
    }
    assert {version.split(".")[0] for version in versions} == {"5", "7"}
    assert not any(row["name"] == "@queuecumber/openapi" for row in rows)
