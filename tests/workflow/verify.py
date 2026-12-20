# SPDX-FileCopyrightText: Queuecumber contributors

"""Private Compose network and single-slot workers for the workflow contract."""

from tests.support.compose import command, dc, project, reports


def lab(*args: str) -> str:
    """Run a command in the isolated test environment."""
    return dc("exec", "-T", "-e", "QUEUECUMBER_APP=batch", "test", *args, timeout=240)


def switch() -> None:
    """Exercise a build switch during a running workflow."""

    def start(build: str) -> str:
        name = project + "-" + build
        dc(
            "run",
            "-d",
            "--no-deps",
            "--name",
            name,
            "-v",
            "/local",
            "-e",
            "QUEUECUMBER_APP=batch",
            "-e",
            "QUEUECUMBER_BUILD=" + build,
            "test",
            "queuecumber",
            "worker",
            "start",
        )
        return name

    a = start("001")
    volume = command("docker", "inspect", "--format", "{{(index .Mounts 0).Name}}", a)
    assert volume
    r = lab("python", "tests/workflow/switch.py", "begin").splitlines()[-1]
    command("docker", "kill", a)
    (reports / "a.log").write_text(command("docker", "logs", a))
    command("docker", "rm", "-v", a)
    assert (
        volume
        not in command(
            "docker",
            "volume",
            "ls",
            "-q",
            "--filter",
            "name=" + volume,
        ).splitlines()
    )
    b = start("next")
    lab("python", "tests/workflow/switch.py", "ready")
    lab(
        "python",
        "tests/control/rollout.py",
        "deployment",
        "activate",
        "--group",
        "cloud",
        "--generation",
        "1",
        "--build",
        "next",
        "--key",
        "switch",
    )
    report = lab("python", "tests/workflow/switch.py", "end", r)
    (reports / "switch.json").write_text(report + "\n")
    (reports / "b.log").write_text(command("docker", "logs", b))
    print(report)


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
                "tests/replay",
                "tests/workflow",
                "--junitxml=/tmp/results.xml",
            ),
        )
        switch()
    finally:
        dc("cp", "test:/tmp/results.xml", str(reports / "results.xml"), check=False)
        (reports / "compose.log").write_text(dc("logs", check=False))
        dc("down", "-v", "--remove-orphans")
        command("docker", "image", "rm", project + "-runtime", check=False)


if __name__ == "__main__":
    main()
