# SPDX-FileCopyrightText: Queuecumber contributors

"""AC-705. Scanner result for an indirect dependency."""

import pytest

from tools.supply import check_requirements, gate, inventory, scan_images


def test_ac705_external_services_are_inventory_only() -> None:
    rows = inventory()
    containers = {
        row["name"]: row["version"] for row in rows if row["source"] == "container"
    }
    assert containers.pop("postgres:15").startswith("sha256:")
    assert containers.pop("edoburu/pgbouncer").startswith("sha256:")
    assert containers.pop("rabbitmq:4.2-management").startswith("sha256:")
    assert {name.split(":")[0] for name in containers} == {"rust", "python"}
    assert set(scan_images(rows)) == {
        "qc:check",
        *(f"{name}@{digest}" for name, digest in containers.items()),
    }


def test_ac705() -> None:
    component = next(v for v in inventory() if v["name"] == "referencing")
    report = {
        "Results": [
            {
                "Vulnerabilities": [
                    {
                        "PkgName": component["name"],
                        "InstalledVersion": component["version"],
                        "Severity": "CRITICAL",
                        "FixedVersion": "9.0.0",
                        "VulnerabilityID": "TEST-001",
                    },
                ],
            },
        ],
    }
    with pytest.raises(ValueError, match=r"referencing.*9.0.0"):
        gate(report)
    gate({"Results": [{"Target": "updated", "Vulnerabilities": []}]})
    with pytest.raises(ValueError, match="missing scan results"):
        gate({})


def test_ac705_compatible_versions() -> None:
    requirements = ["PyYAML~=6.0.5", "psycopg[binary]~=3.3.10", "protoc-wheel-0~=30.2"]
    locked = {"pyyaml": "6.0.7", "psycopg": "3.3.11", "protoc-wheel-0": "30.4"}
    check_requirements(requirements, locked)
    for wrong in ("3.3.9", "3.4.0", "4.0.0"):
        with pytest.raises(ValueError, match="psycopg"):
            check_requirements(requirements, {**locked, "psycopg": wrong})
    with pytest.raises(ValueError, match="PyYAML"):
        check_requirements(requirements, {})


def test_ui_compiler_and_openapi_generator_have_compatible_typescript() -> None:
    rows = inventory()
    versions = {
        row["version"]
        for row in rows
        if row["source"] == "npm/ui" and row["name"] == "typescript"
    }
    assert {version.split(".")[0] for version in versions} == {"5", "7"}
    assert not any(row["name"] == "@queuecumber/openapi" for row in rows)
