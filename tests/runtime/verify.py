# SPDX-FileCopyrightText: Queuecumber contributors

"""Two independent worker Compose projects share the disposable database network."""

import json
import os
import re
import subprocess
import time
from typing import Any

from tests.support.compose import command, dc, project, reports, test


def worker(build: str, *args: str, check: bool = True) -> str:
    """Run a Compose command against the specified worker build."""
    os.environ.update(LAB=project, BUILD=build)
    return command(
        "docker",
        "compose",
        "-p",
        project + build,
        "-f",
        "tests/runtime/worker.yaml",
        *args,
        check=check,
    )


def lab(*args: str) -> str:
    """Run a command in the isolated test environment."""
    return dc("exec", "-T", "-e", "QUEUECUMBER_APP=runtime", "test", *args)


# Each worker phase emits a different JSON value.
def phase(action: str, *args: str) -> Any:  # noqa: ANN401
    """Run one phase of the worker scenario."""
    return json.loads(
        lab("python", "tests/runtime/control.py", action, *args).splitlines()[-1],
    )


def cli(*args: str) -> str:
    """Run a management CLI command."""
    return lab("python", "tests/control/rollout.py", *args)


def activate(build: str, gen: int) -> str:
    """Activate a build using the observed generation."""
    return cli(
        "deployment",
        "activate",
        "--group",
        "cloud",
        "--build",
        build,
        "--generation",
        str(gen),
        "--key",
        "roll-" + build,
    )


def touch(build: str, name: str) -> None:
    """Create a marker observed by the test activity."""
    # Fixed marker shared with the isolated worker container.
    worker(build, "exec", "-T", "worker", "touch", "/tmp/" + name)  # noqa: S108


def logs_until(build: str, pattern: str, count: int = 1) -> str:
    """Wait for the expected log message."""
    end = time.monotonic() + 14
    while time.monotonic() < end:
        logs = worker(build, "logs", "--no-color")
        if logs.count(pattern) >= count:
            return logs
        time.sleep(0.2)
    raise TimeoutError(pattern)


def _failed_warmup(gen: int) -> None:
    print("AC-201/204 warm-up failure", flush=True)
    os.environ["FAIL_WARM"] = "yes"
    worker("b", "up", "-d")
    failed = logs_until("b", "restart limit pool=async_io", 2)
    assert failed.count("backoff pool=async_io") == 6
    assert "executor ready pool=async_io" not in failed
    assert failed.count('"event": "close"') == 8
    assert failed.count('"event": "open"') == 10
    phase("health", "b", "503")
    phase("health", "b", "503", "startupz")
    phase("health", "b", "200", "livez")
    try:
        activate("b", gen)
    except subprocess.CalledProcessError as e:
        rejection = e.stdout
    else:
        msg = "unready build activated"
        raise AssertionError(msg)
    assert "no ready compatible capacity" in rejection
    assert phase("generation") == gen
    phase("success", phase("start", "still-a"), "a")
    (reports / "failed-b.log").write_text(failed)
    worker("b", "down", "-v")
    os.environ["FAIL_WARM"] = "no"
    worker("b", "up", "-d")
    phase("health", "b", "200")


def _drain(gen: int) -> None:
    print("AC-204/205 activation and planned drain", flush=True)
    sid = phase("session", "a")
    slow = phase("running", "hold-rollout")
    timer = phase("timer")
    touch("a", "suppress")
    for _ in range(2):
        assert int(activate("b", gen)) == gen + 1
    gen += 1
    phase("mode", sid, "DRAINING")
    for _ in range(2):
        assert (
            json.loads(
                cli("worker", "drain", "--session", sid, "--generation", str(gen)),
            )
            == "DRAINING"
        )
    phase("health", "a", "503")
    phase("switch", slow, timer)
    phase("renewed", slow)
    logs = logs_until("a", "drain warning")
    pid_event = next(
        json.loads(line.split("| ", 1)[1])
        for line in reversed(logs.splitlines())
        if '"event": "call"' in line and '"attempt"' in line and "dispatch" not in line
    )
    assert not any(
        pid_event["resource"] in line and '"event": "close"' in line
        for line in logs.splitlines()
    )
    touch("a", "hold-rollout")
    phase("success", slow, "a")
    phase("mode", sid, "DRAINED")
    logs = logs_until("a", "DRAINED")
    assert (
        sum(
            pid_event["resource"] in line and '"event": "close"' in line
            for line in logs.splitlines()
        )
        == 1
    )
    (reports / "drained-a.log").write_text(logs)
    worker("a", "up", "-d", "--force-recreate")
    phase("health", "a", "200")
    phase("success", phase("start", "old-restarted"), "b")


def _shutdown(measurements: dict) -> None:
    print("AC-205 SIGTERM and SIGKILL", flush=True)
    sid = phase("session", "b")
    job = phase("running", "hold-term")
    worker("b", "kill", "-s", "SIGTERM", "worker")
    phase("mode", sid, "DRAINING")
    touch("b", "hold-term")
    phase("mode", sid, "DRAINED")
    (reports / "term-b.log").write_text(logs_until("b", "DRAINED"))
    worker("b", "up", "-d", "--force-recreate")
    phase("health", "b", "200")
    phase("success", job, "b")
    interrupted = phase("running", "hold-kill")
    worker("b", "kill", "-s", "SIGKILL", "worker")
    phase("expire", interrupted)
    worker("b", "up", "-d", "--force-recreate")
    phase("health", "b", "200")
    phase("stale", interrupted)
    # An external stop has a hard budget, unlike the planned drain above.
    interrupted = phase("running", "hold-budget")
    then = time.monotonic()
    worker("b", "kill", "-s", "SIGTERM", "worker")
    logs = logs_until("b", "termination budget exhausted")
    assert "DRAINED" not in logs
    measurements["termination_seconds"] = time.monotonic() - then
    assert 5.5 <= measurements["termination_seconds"] < 10
    (reports / "budget-b.log").write_text(logs)
    phase("expire", interrupted)
    worker("b", "up", "-d", "--force-recreate")
    phase("health", "b", "200")
    phase("stale", interrupted)


def _restart_limit(measurements: dict) -> None:
    print("AC-206", flush=True)
    then = time.monotonic()
    for i in range(4):
        logs = logs_until("b", "executor ready pool=blocking_io", i + 1)
        pid = re.findall(r"executor ready pool=blocking_io .*?pid=(\d+)", logs)[-1]
        worker("b", "exec", "-T", "worker", "sh", "-c", "kill -KILL " + pid)
    logs = logs_until("b", "restart limit pool=blocking_io")
    assert logs.count("backoff pool=blocking_io") == 3
    assert logs.count("executor ready pool=blocking_io") == 4
    measurements["crash_loop_seconds"] = time.monotonic() - then
    phase("health", "b", "503")
    phase("health", "b", "200", "livez")
    phase("success", phase("start", "survivor"), "b")
    measurements["metrics"] = phase("health", "b", "200", "metrics")
    measurements["sessions"] = phase("sessions")


def run() -> None:
    """Measure worker recovery and rollout behavior across two builds."""
    measurements: dict = {}
    then = time.monotonic()
    worker("a", "up", "-d")
    phase("health", "a", "200")
    phase("health", "a", "200", "startupz")
    measurements["warmup_seconds"] = time.monotonic() - then
    gen = phase("generation")
    assert int(activate("a", gen)) == gen + 1
    gen += 1
    print("AC-202", flush=True)
    mixed = phase("mixed")
    measurements.update(mixed)
    logs_until("a", "Python loop heartbeat timeout")
    print("AC-203", flush=True)
    owner = phase("running", "hold-outage")
    then = time.monotonic()
    dc("stop", "-t", "0", "pool")
    queued = phase("offline", owner)
    measurements["outage_seconds"] = time.monotonic() - then
    dc("start", "pool")
    phase("health", "a", "200")
    touch("a", "hold-outage")
    phase("success", queued, "a")
    for r in (owner, mixed["stuck"]):
        phase("stale", r)
    _failed_warmup(gen)
    _drain(gen)
    _shutdown(measurements)
    _restart_limit(measurements)
    (reports / "measurements.json").write_text(json.dumps(measurements, indent=2))
    print({k: v for k, v in measurements.items() if k != "sessions"}, flush=True)


def main() -> None:
    """Run the checks for this test environment."""
    print(reports, flush=True)
    try:
        dc("build", "test", timeout=900)
        dc("up", "-d", "--wait", "--no-build", "db", "pool", "test")
        test("python", "--version")
        command("docker", "version")
        dc("exec", "-T", "db", "postgres", "--version")
        test("pyrefly", "check")
        test("queuecumber", "--version")
        lab("queuecumber", "db", "migrate")
        print(lab("pytest", "-q", "-p", "no:cacheprovider", "tests/runtime"))
        run()
    finally:
        for build in ("a", "b"):
            (reports / (build + ".log")).write_text(worker(build, "logs", check=False))
            worker(build, "down", "-v")
        (reports / "infra.log").write_text(dc("logs", check=False))
        dc("down", "-v")
        command("docker", "image", "rm", project + "-runtime", check=False)


if __name__ == "__main__":
    main()
