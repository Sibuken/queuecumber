# SPDX-FileCopyrightText: Queuecumber contributors

"""Run AC-801 on the first profile in an isolated Compose project."""

from tests.support.compose import command, dc, project, reports


def lab(*args: str) -> str:
    """Run a command in the isolated test environment."""
    return dc(
        "exec",
        "-T",
        "-e",
        "QC_BACKEND_LAB=postgres",
        "-e",
        "QUEUECUMBER_APP=tests.backends.catalog:app",
        "test",
        *args,
    )


def main() -> None:
    """Run the checks for this test environment."""
    print(reports, flush=True)
    try:
        command("git", "rev-parse", "HEAD")
        dc("build", "test", timeout=900)
        dc("up", "-d", "--wait", "--no-build", "db", "pool", "test")
        dc("exec", "-T", "db", "postgres", "--version")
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
