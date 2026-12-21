# SPDX-FileCopyrightText: Queuecumber contributors

"""Run AC-801 on a selected profile in an isolated Compose project."""

from tests.support.compose import command, compose, dc, project, reports

from .profiles import selected


def lab(*args: str) -> str:
    """Run a command in the isolated test environment."""
    return dc(
        "exec",
        "-T",
        "-e",
        f"QC_BACKEND_LAB={selected().name}",
        "-e",
        f"QUEUECUMBER_BACKEND={selected().provider}",
        "-e",
        "QUEUECUMBER_APP=tests.backends.catalog:app",
        "test",
        *args,
    )


def main() -> None:
    """Run the checks for this test environment."""
    profile = selected()
    # Each lab owns the entire stack. Never inherit another provider's DSNs.
    compose.extend(["-f", profile.compose_file])
    print(reports, flush=True)
    try:
        command("git", "rev-parse", "HEAD")
        dc("build", "test", timeout=900)
        dc("up", "-d", "--wait", "--no-build", *profile.services, "test")
        dc("exec", "-T", *profile.version)
        lab("python", "--version")
        lab("queuecumber", "--version")
        lab("queuecumber", "db", "migrate")
        capabilities = lab("python", "-m", "tests.backends.profiles")
        (reports / "capabilities.json").write_text(capabilities + "\n")
        print(capabilities)
        print(
            lab(
                "pytest",
                "-p",
                "no:cacheprovider",
                "-v",
                "--tb=short",
                "tests/backends",
                "--junitxml=/tmp/results.xml",
            ),
        )
    finally:
        dc("cp", "test:/tmp/results.xml", str(reports / "results.xml"), check=False)
        dc("down", "-v", "--remove-orphans")
        command("docker", "image", "rm", project + "-runtime", check=False)


if __name__ == "__main__":
    main()
