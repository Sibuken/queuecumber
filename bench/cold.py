# SPDX-FileCopyrightText: Queuecumber contributors

"""AC-702, AC-706. Wake a Compose service from zero for each source of demand."""

import json
import math
import re
from datetime import datetime, timedelta
from pathlib import Path
from unittest.mock import patch

from bench.load import record, resources
from examples.lab.release import empty
from queuecumber.scheduling import schedule_definition
from tests.release.lab import Lab, wait
from tests.support.postgres import call as apply

REASONS = ("timer", "retry", "schedule", "lease")
REPEATS = 5


def startup(logs: str, pool: str) -> tuple[int, int]:
    """Extract executor startup times from worker logs."""
    db = re.findall(r"^worker db_connected elapsed_us=(\d+)$", logs, re.MULTILINE)
    python = re.findall(
        rf"^executor ready pool={re.escape(pool)} .* startup_us=(\d+)$",
        logs,
        re.MULTILINE,
    )
    if len(db) != 1 or len(python) != 1:
        msg = f"Missing or ambiguous startup for {pool}"
        raise ValueError(msg)
    return int(db[0]), int(python[0])


def entry_time(entries: list[dict], attempt: str) -> float:
    """Find when work first became eligible."""
    stamps = [
        event["timestamp"] for event in entries if event.get("message") == "Started"
    ]
    if len(stamps) != 1:
        msg = f"Expected exactly one Started for {attempt}"
        raise ValueError(msg)
    return datetime.fromisoformat(stamps[0]).timestamp()


def durations(row: dict) -> dict[str, float]:
    # PostgreSQL, Docker and the executor share one VM clock. The two
    # monotonic durations are nested in container-to-claim, not additive.
    """Calculate the phases of a cold start."""
    intervals = {
        "detection": (row["detected"] - row["due"]) * 1000,
        "container": (row["container"] - row["detected"]) * 1000,
        "postgres": row["db_us"] / 1000,
        "python": row["python_us"] / 1000,
        "claim": (row["claim"] - row["container"]) * 1000,
        "executor": (row["entered"] - row["claim"]) * 1000,
        "total": (row["entered"] - row["due"]) * 1000,
    }
    if any(not math.isfinite(x) or x < 0 for x in intervals.values()):
        msg = "Invalid cold start timeline"
        raise ValueError(msg)
    return intervals


def prepare(lab: Lab, reason: str, name: str) -> tuple[str | None, datetime]:
    """Prepare a workload for the selected wake-up path."""
    if reason == "schedule":
        definition = schedule_definition(
            name,
            empty,
            "scheduled",
            tenant="test",
            at=lab.one("select clock_timestamp()") + timedelta(seconds=10),
        )
        apply(
            lab.db,
            "schedule",
            namespace="cloud",
            tenant="test",
            name=name,
            definition=definition,
        )
        return None, lab.one("select next_at from schedules where name=%s", name)
    if reason == "lease":
        run = lab.start("probe", workflow="cloud.recovery_probe.v1")
        query = """select least(lease_until,attempt_deadline) from attempts
            where run_id=%s and step_id<>'' and state='RUNNING'"""
        wait(lambda: lab.one(query, run))
        lab.compose("a", "kill")
        return run, lab.one(query, run)
    run = lab.start(reason)
    query = (
        "select due_at from timers where run_id=%s and state='ARMED'"
        if reason == "timer"
        else """
            select greatest(due_at,retry_at) from commands join
                steps using(run_id,step_id)
            where run_id=%s and commands.state='READY' and
                steps.state='RETRY_WAIT'
            """
    )
    return run, wait(lambda: lab.one(query, run))


def watcher_binary(lab: Lab) -> str:
    """Locate the native host binary built before the benchmark."""
    return str(
        Path(lab.env.get("CARGO_TARGET_DIR", "target")) / "debug" / "queuecumber",
    )


def measure(lab: Lab, reason: str, index: int) -> None:
    """Measure the selected workload and record its outcome."""
    name = f"cold-{index}"
    run, due = prepare(lab, reason, name)
    lab.remove("a")
    if lab.one("select wake_demand('default',null)"):
        msg = "Unexpected pending work before cold start"
        raise RuntimeError(msg)
    with patch.dict(lab.env, WATCH_DSN=lab.dsn):
        observed = lab.cmd(
            watcher_binary(lab),
            "watch",
            lab.name + "a",
            "--file",
            str(lab.compose_file),
            "--once",
            timeout=55,
        )
    event = json.loads(observed.splitlines()[-1])
    if not event["started"]:
        msg = "Expected the watcher to start a stopped worker"
        raise RuntimeError(msg)
    detected = datetime.fromisoformat(event["detected_at"])
    cid = lab.compose("a", "ps", "-q", "worker")
    started = lab.cmd("docker", "inspect", "-f", "{{.State.StartedAt}}", cid)
    if reason == "schedule":
        run = wait(
            lambda: lab.one("select run_id from schedule_slots where name=%s", name),
        )
    wait(
        lambda: lab.one("select status from runs where run_id=%s", run) == "SUCCEEDED",
        120,
    )
    if lab.db.execute(
        """
            select count(*) filter(where data->>'event'='WorkflowStarted'),
            count(*) filter(where data->>'event'='WorkflowSucceeded') from
                history where run_id=%s
            """,
        (run,),
    ).fetchone() != (1, 1):
        msg = "Expected one workflow start and one successful completion"
        raise RuntimeError(msg)
    first_attempt = lab.db.execute(
        """
        select a.attempt_id,c.pool,a.began_at
        from attempts a join commands c using(command_id)
        where a.run_id=%s and a.began_at >= %s order by a.began_at limit 1""",
        (run, detected),
    ).fetchone()
    if first_attempt is None:
        msg = "Missing first attempt after cold start"
        raise RuntimeError(msg)
    attempt, pool, claim = first_attempt
    if pool != ("workflow" if reason in ("timer", "schedule") else "async_io"):
        msg = "Unexpected pool for cold start"
        raise RuntimeError(msg)
    # The collector commits after the task. Wait outside the measured interval.
    entries = wait(
        lambda: lab.one("select entries from log_buffers where attempt_id=%s", attempt),
        seconds=5,
    )
    logs = lab.cmd("docker", "logs", cid)
    db_us, python_us = startup(logs, pool)
    row = {
        "reason": reason,
        "run": str(run),
        "attempt": str(attempt),
        "pool": pool,
        "due": due.timestamp(),
        "detected": detected.timestamp(),
        "container": datetime.fromisoformat(started).timestamp(),
        "claim": claim.timestamp(),
        "entered": entry_time(entries, str(attempt)),
        "db_us": db_us,
        "python_us": python_us,
    }
    ms = durations(row)
    record(lab, "cold.jsonl", row)
    print("cold", reason, index, round(ms["total"], 3), "ms", flush=True)


def cold(lab: Lab, repeats: int = 1) -> None:
    """Measure how long each source of demand takes to wake a worker."""
    lab.up("a")
    lab.activate("a", 1)
    wait(lambda: lab.one("select count(*) from runs where closed_at is null") == 0)
    lab.env["QUEUECUMBER_POOLS"] = '{"async_io":0}'
    resources(lab)
    for index in range(repeats):
        for reason in REASONS:
            measure(lab, reason, index)
    print("AC-702 passed", flush=True)


if __name__ == "__main__":
    with Lab() as lab:
        cold(lab, REPEATS)
