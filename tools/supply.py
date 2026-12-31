# SPDX-FileCopyrightText: Queuecumber contributors

"""Generate a lock-based inventory and reject incomplete or critical Trivy scans."""

import json
import re
import sys
import tomllib
from pathlib import Path
from typing import TYPE_CHECKING

from packaging.requirements import Requirement
from packaging.utils import canonicalize_name

if TYPE_CHECKING:
    from collections.abc import Iterator


def check_requirements(requirements: list[str], locked: dict[str, str]) -> None:
    """Verify locked requirements against the installed packages."""
    for spec in requirements:
        requirement = Requirement(spec)
        version = locked.get(canonicalize_name(requirement.name))
        if version is None or version not in requirement.specifier:
            msg = f"unlocked requirement {spec}, found {version}"
            raise ValueError(msg)


NAMED_STAGE_FIELDS = 4


def _images(rows: list[dict]) -> None:
    # Docker's empty filesystem is built in. There is no registry image to pin.
    stages = {"scratch"}
    bases = []
    for line in Path("Dockerfile").read_text().splitlines():
        if line.startswith("FROM "):
            parts = line.split()
            if parts[1] not in stages:
                bases.append(parts[1])
            if len(parts) == NAMED_STAGE_FIELDS and parts[2].lower() == "as":
                stages.add(parts[3])
    sources = {"Dockerfile": bases}
    for path in (
        "compose.yaml",
        "tests/subscriptions/compose.yaml",
        "examples/managed_subscriptions/compose.yaml",
    ):
        sources[path] = re.findall(
            r"^ +image: (?!\$)(\S+)",
            Path(path).read_text(),
            re.MULTILINE,
        )
    for filename, images in sources.items():
        if not images:
            msg = f"missing images in {filename}"
            raise ValueError(msg)
        for image in images:
            if not re.fullmatch(r"[^@]+@sha256:[a-f0-9]{64}", image):
                msg = f"unlocked image in {filename}: {image}"
                raise ValueError(msg)
            name, version = image.split("@")
            rows.append(
                {
                    "source": "container",
                    "name": name,
                    "version": version,
                    "file": filename,
                },
            )


def inventory() -> list[dict]:
    """Collect component identities and versions."""
    rows = []

    def add(source: str, name: str, version: str) -> None:
        rows.append({"source": source, "name": name, "version": version})

    for package in tomllib.loads(Path("Cargo.lock").read_text())["package"]:
        add("cargo", package["name"], package["version"])
    locks = {}
    for package in tomllib.loads(Path("uv.lock").read_text())["package"]:
        if "registry" in package["source"]:
            add("pip", package["name"], package["version"])
            locks[canonicalize_name(package["name"])] = package["version"]
    config = tomllib.loads(Path("pyproject.toml").read_text())
    requirements = [
        *config["project"]["dependencies"],
        *config["dependency-groups"]["dev"],
    ]
    for extra in config["project"]["optional-dependencies"].values():
        requirements.extend(extra)
    check_requirements(requirements, locks)
    for folder in ("ui", "docs"):
        for path, pkg in json.loads(Path(folder, "package-lock.json").read_text())[
            "packages"
        ].items():
            if "node_modules/" in path and not pkg.get("link"):
                add("npm/" + folder, path.split("node_modules/")[-1], pkg["version"])
    _images(rows)
    return rows


def scan_images(rows: list[dict]) -> Iterator:
    """Scan the application and its build and runtime bases."""
    yield "qc:check"
    for row in rows:
        if row["source"] == "container" and row["file"] == "Dockerfile":
            yield f"{row['name']}@{row['version']}"


def gate(report: dict) -> None:
    """Reject missing or disallowed scan findings."""
    if not report.get("Results"):
        msg = "missing scan results"
        raise ValueError(msg)
    errors = []
    for result in report["Results"]:
        if "Target" not in result and "Vulnerabilities" not in result:
            msg = "invalid result"
            raise ValueError(msg)
        errors.extend(
            (
                f"{finding['PkgName']} {finding['InstalledVersion']} "
                f"{finding['VulnerabilityID']} -> "
                f"{finding.get('FixedVersion') or 'unfixed'}"
            )
            for finding in result.get("Vulnerabilities", [])
            if finding["Severity"] == "CRITICAL"
        )
    if errors:
        raise ValueError("\n".join(errors))


if __name__ == "__main__":
    rows = inventory()
    if sys.argv[1:] == ["--images"]:
        print(*scan_images(rows), sep="\n")
    else:
        print(json.dumps(rows, indent=2))
        for name in sys.argv[1:]:
            gate(json.loads(Path(name).read_text()))
