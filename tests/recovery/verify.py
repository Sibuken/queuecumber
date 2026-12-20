# SPDX-FileCopyrightText: Queuecumber contributors

"""AC-111. Recovery fault matrix."""

import json

from tests.support.compose import command, dc, project, reports, test


def scenario(mode: str) -> None:
    """Run a recovery scenario in isolation."""
    print(mode, flush=True)
    test("python", "tests/recovery/phase.py", "clean")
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
        command("docker", "inspect", "--format", "{{json .Mounts}}", cid),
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
            # Fixed marker shared with the isolated worker container.
            "/tmp/"  # noqa: S108
            + {
                "suppress": "suppress",
                "commit": "lose-commit",
                "before": "before-send",
            }[mode],
        )
    run = test("python", "tests/recovery/phase.py", "begin", mode).splitlines()[-1]
    command("docker", "kill", cid)
    logs = command("docker", "logs", cid)
    (reports / f"{mode}-a.log").write_text(logs)
    command("docker", "rm", "-v", cid)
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
    report = test("python", "tests/recovery/phase.py", "end", mode, run)
    (reports / f"{mode}.json").write_text(report + "\n")
    if mode == "before":
        assert "not sent" in logs
    if mode == "commit":
        assert "DUPLICATE" in logs
    (reports / f"{mode}-b.log").write_text(dc("logs", "b"))
    dc("stop", "-t", "3", "b")
    dc("rm", "-f", "-v", "b")


def main() -> None:
    """Run the checks for this test environment."""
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
        print(
            test(
                "pytest",
                "-q",
                "--tb=short",
                "-x",
                "-p",
                "no:cacheprovider",
                "tests/recovery",
                "tests/integration",
                "tests/replay",
            ),
        )
        for mode in ("timer", "suppress", "commit", "before", "safe", "review"):
            scenario(mode)
    finally:
        (reports / "compose.log").write_text(dc("logs", check=False))
        dc("down", "-v", "--remove-orphans")
        command("docker", "image", "rm", project + "-runtime", check=False)


if __name__ == "__main__":
    main()
