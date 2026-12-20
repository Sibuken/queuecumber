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
