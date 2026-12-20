"""AC-705. Scanner result for an indirect dependency."""

import pytest

from tools.supply import gate, inventory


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
