# SPDX-FileCopyrightText: Queuecumber contributors

"""Private Compose network and competing schedulers."""

from tests.support.compose import command, dc, project, reports


def lab(*args: str) -> str:
    """Run a command in the isolated test environment."""
    return dc(
        "exec",
        "-T",
        "-e",
        "QUEUECUMBER_APP=scheduler",
        "test",
        *args,
        timeout=240,
    )


def outage() -> None:
    """Check scheduler recovery after an interruption."""
    run = lab("python", "tests/scheduling/outage.py", "begin").splitlines()[-1]
    name = project + "-rate"
    dc(
        "run",
        "-d",
        "--no-deps",
        "--name",
        name,
        "-e",
        "QUEUECUMBER_APP=scheduler",
        "test",
        "queuecumber",
        "worker",
        "start",
    )
    try:
        command(
            "docker",
            "exec",
            name,
            "python",
            "-c",
            "import time,pathlib; p=pathlib.Path('/tmp/at-permit'); "
            "end=time.monotonic()+12\nwhile not p.exists() and "
            "time.monotonic()<end:time.sleep(.03)\nassert p.exists()",
        )
        dc("stop", "-t", "1", "pool")
        # Fixed marker shared with the isolated worker container.
        command("docker", "exec", name, "touch", "/tmp/request")  # noqa: S108
        print(lab("python", "tests/scheduling/outage.py", "offline"))
        dc("start", "pool")
        result = lab("python", "tests/scheduling/outage.py", "end", run)
        (reports / "outage.json").write_text(result + "\n")
        print(result)
    finally:
        (reports / "worker.log").write_text(
            command("docker", "logs", name, check=False),
        )


def main() -> None:
    """Run the checks for this test environment."""
    print(reports, flush=True)
    try:
        dc("build", "test", timeout=900)
        dc("up", "-d", "--wait", "--no-build", "db", "pool", "test", "cloud")
        dc("exec", "-T", "db", "postgres", "--version")
        for tool in ("python", "queuecumber", "pyrefly", "protoc"):
            lab(tool, "--version")
        lab("queuecumber", "db", "migrate")
        lab("pyrefly", "check")
        print(
            lab(
                "pytest",
                "-p",
                "no:cacheprovider",
                "-v",
                "-s",
                "--tb=short",
                "tests/scheduling",
                "--junitxml=/tmp/results.xml",
            ),
        )
        outage()
    finally:
        dc("cp", "test:/tmp/results.xml", str(reports / "results.xml"), check=False)
        (reports / "compose.log").write_text(dc("logs", check=False))
        dc("down", "-v", "--remove-orphans")
        command("docker", "image", "rm", project + "-runtime", check=False)


if __name__ == "__main__":
    main()
