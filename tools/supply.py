"""Generate a lock-based inventory and reject incomplete or critical Trivy scans."""

import json
import re
import sys
import tomllib
from pathlib import Path


def inventory():
    rows = []

    def add(source, name, version):
        rows.append(dict(source=source, name=name, version=version))

    for package in tomllib.loads(Path("Cargo.lock").read_text())["package"]:
        add("cargo", package["name"], package["version"])
    locks = set()
    for package in tomllib.loads(Path("uv.lock").read_text())["package"]:
        if "registry" in package["source"]:
            add("pip", package["name"], package["version"])
            locks.add(package["name"] + "==" + package["version"])
    config = tomllib.loads(Path("pyproject.toml").read_text())
    for dep in config["project"]["dependencies"] + config["dependency-groups"]["dev"]:
        if re.sub(r"\[.*?\]", "", dep).lower() not in locks:
            raise ValueError("unlocked requirement " + dep)
    for folder in ("ui", "docs"):
        for path, pkg in json.loads(Path(folder, "package-lock.json").read_text())[
            "packages"
        ].items():
            if path:
                add("npm/" + folder, path.split("node_modules/")[-1], pkg["version"])
    for filename in ("Dockerfile", "compose.yaml"):
        for image in re.findall(
            r"^(?:FROM| +image:) (\S+@sha256:[a-f0-9]{64})",
            Path(filename).read_text(),
            re.M,
        ):
            add("container", *image.split("@"))
    if len([r for r in rows if r["source"] == "container"]) < 4:
        raise ValueError("unlocked image")
    return rows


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
    print(json.dumps(inventory(), indent=2))
    for name in sys.argv[1:]:
        gate(json.loads(Path(name).read_text()))
