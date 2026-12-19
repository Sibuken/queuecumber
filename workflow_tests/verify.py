"""Private Compose network and single-slot workers for the workflow contract."""

import sys
from pathlib import Path

sys.path.insert(0, str(Path("tests").resolve()))
from verify import command, dc, project, reports  # noqa: E402


def lab(*args):
    return dc("exec", "-T", "-e", "QUEUECUMBER_APP=batch", "test", *args, timeout=240)


def switch():
    def start(build):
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
    r = lab("python", "workflow_tests/switch.py", "begin").splitlines()[-1]
    command("docker", "kill", a)
    (reports / "a.log").write_text(command("docker", "logs", a))
    command("docker", "rm", "-v", a)
    assert (
        volume
        not in command(
            "docker", "volume", "ls", "-q", "--filter", "name=" + volume
        ).splitlines()
    )
    b = start("next")
    lab("python", "workflow_tests/switch.py", "ready")
    lab(
        "queuecumber",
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
    report = lab("python", "workflow_tests/switch.py", "end", r)
    (reports / "switch.json").write_text(report + "\n")
    (reports / "b.log").write_text(command("docker", "logs", b))
    print(report)


def main():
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
                "workflow_tests",
                "--junitxml=/tmp/results.xml",
            )
        )
        switch()
    finally:
        dc("cp", "test:/tmp/results.xml", str(reports / "results.xml"), check=False)
        (reports / "compose.log").write_text(dc("logs", check=False))
        dc("down", "-v", "--remove-orphans")
        command("docker", "image", "rm", project + "-runtime", check=False)


if __name__ == "__main__":
    main()
