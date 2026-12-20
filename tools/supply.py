"""Generate a lock-based inventory and reject incomplete or critical Trivy scans."""

import json
import re
import sys
import tomllib
from pathlib import Path

from packaging.requirements import Requirement
from packaging.utils import canonicalize_name


def check_requirements(requirements: list[str], locked: dict[str, str]) -> None:
    for spec in requirements:
        requirement = Requirement(spec)
        version = locked.get(canonicalize_name(requirement.name))
        if version is None or version not in requirement.specifier:
            raise ValueError(f"unlocked requirement {spec}, found {version}")


def inventory():
    rows = []

    def add(source, name, version):
        rows.append(dict(source=source, name=name, version=version))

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
    stages = set()
    bases = []
    for line in Path("Dockerfile").read_text().splitlines():
        if line.startswith("FROM "):
            parts = line.split()
            if parts[1] not in stages:
                bases.append(parts[1])
            if len(parts) == 4 and parts[2].lower() == "as":
                stages.add(parts[3])
    services = re.findall(
        r"^ +image: (?!\$)(\S+)", Path("compose.yaml").read_text(), re.M
    )
    for filename, images in (("Dockerfile", bases), ("compose.yaml", services)):
        if not images:
            raise ValueError(f"missing images in {filename}")
        for image in images:
            if not re.fullmatch(r"[^@]+@sha256:[a-f0-9]{64}", image):
                raise ValueError(f"unlocked image in {filename}: {image}")
            name, version = image.split("@")
            rows.append(
                dict(source="container", name=name, version=version, file=filename)
            )
    return rows


def scan_images(rows):
    """Scan the application and its build and runtime bases."""
    yield "qc:check"
    for row in rows:
        if row["source"] == "container" and row["file"] == "Dockerfile":
            yield f"{row['name']}@{row['version']}"


def gate(report):
    if not report.get("Results"):
        raise ValueError("missing scan results")
    errors = []
    for result in report["Results"]:
        if "Target" not in result and "Vulnerabilities" not in result:
            raise ValueError("invalid result")
        for finding in result.get("Vulnerabilities", []):
            if finding["Severity"] == "CRITICAL":
                errors.append(
                    f"{finding['PkgName']} {finding['InstalledVersion']} {finding['VulnerabilityID']} -> {finding.get('FixedVersion') or 'unfixed'}"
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
