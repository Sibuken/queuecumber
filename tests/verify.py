"""AC-111. Run on the Docker host. Never expose the Docker socket to a worker."""

from pathlib import Path
import json
import subprocess
from uuid import uuid4

project = "qc" + uuid4().hex
reports = Path("reports") / project
reports.mkdir(parents=True)
compose = ["docker", "compose", "-p", project]


def command(*args: str, timeout: int = 120, check: bool = True) -> str:
    with (reports / "commands.log").open("a") as log:
        print(*args, file=log, flush=True)
        result = subprocess.run(
            args,
            text=True,
            stdout=subprocess.PIPE,
            stderr=subprocess.STDOUT,
            timeout=timeout,
        )
        print(result.stdout, file=log)
        if check and result.returncode:
            print(result.stdout[-3000:])
            result.check_returncode()
        return result.stdout.strip()


def dc(*args: str, **kwargs) -> str:
    return command(*compose, *args, **kwargs)


def test(*args: str) -> str:
    return dc("exec", "-T", "test", *args)


def scenario(mode: str) -> None:
    print(mode, flush=True)
    test("python", "tests/phase.py", "clean")
    dc("up", "-d", "--no-build", "a", "b")
    cid = dc("ps", "-q", "a")
    assert (
        command(
            "docker",
            "inspect",
            "--format",
            '{{index .Config.Labels "com.docker.compose.project"}}',
            cid,
        )
        == project
    )
    mounts = json.loads(
        command("docker", "inspect", "--format", "{{json .Mounts}}", cid)
    )
    (volume,) = [
        m["Name"]
        for m in mounts
        if m["Destination"] == "/local" and m["Type"] == "volume"
    ]
    if mode in ("suppress", "commit", "before"):
        dc(
            "exec",
            "-T",
            "a",
            "touch",
            "/tmp/"
            + {
                "suppress": "suppress",
                "commit": "lose-commit",
                "before": "before-send",
            }[mode],
        )
    run = test("python", "tests/phase.py", "begin", mode).splitlines()[-1]
    command("docker", "kill", cid)
    logs = command("docker", "logs", cid)
    (reports / f"{mode}-a.log").write_text(logs)
    command("docker", "rm", "-v", cid)
    assert (
        volume
        not in command(
            "docker", "volume", "ls", "-q", "--filter", "name=" + volume
        ).splitlines()
    )
    report = test("python", "tests/phase.py", "end", mode, run)
    (reports / f"{mode}.json").write_text(report + "\n")
    if mode == "before":
        assert "not sent" in logs
    if mode == "commit":
        assert "DUPLICATE" in logs
    (reports / f"{mode}-b.log").write_text(dc("logs", "b"))
    dc("stop", "-t", "3", "b")
    dc("rm", "-f", "-v", "b")


def main() -> None:
    print(reports, flush=True)
    dc("config", "-q")
    command("docker", "version")
    try:
        dc("build", "test", timeout=900)
        dc("up", "-d", "--wait", "--no-build", "db", "cloud", "pool", "test")
        test("python", "--version")
        test("protoc", "--version")
        test("pyrefly", "--version")
        dc("exec", "-T", "db", "postgres", "--version")
        test("queuecumber", "--version")
        test("queuecumber", "db", "migrate")
        print(test("pytest", "-q", "-p", "no:cacheprovider", "tests"))
        for mode in ("timer", "suppress", "commit", "before", "safe", "review"):
            scenario(mode)
    finally:
        (reports / "compose.log").write_text(dc("logs", check=False))
        dc("down", "-v", "--remove-orphans")
        command("docker", "image", "rm", project + "-runtime", check=False)


if __name__ == "__main__":
    main()
