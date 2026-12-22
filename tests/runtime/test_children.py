# SPDX-FileCopyrightText: Queuecumber contributors

"""Linux process ownership checks, run only in the disposable test container."""

import json
import os
import subprocess
import time
from pathlib import Path
from typing import TYPE_CHECKING

from tests.support.postgres import call as apply
from tests.support.postgres import connect

if TYPE_CHECKING:
    from collections.abc import Callable


def wait[T](fn: Callable[[], T | None]) -> T:
    """Poll a condition until it succeeds or times out."""
    deadline = time.monotonic() + 10
    while time.monotonic() < deadline:
        if result := fn():
            return result
        time.sleep(0.025)
    msg = "child process barrier"
    raise TimeoutError(msg)


def test_ac206_parent_death_and_reaping() -> None:
    env = dict(
        os.environ,
        QUEUECUMBER_BUILD="probe",
        NODE="orphan",
        QUEUECUMBER_POOLS="{}",  # Exercise four independent restart domains.
        QUEUECUMBER_HTTP="127.0.0.1:0",
    )
    with (
        connect() as db,
        subprocess.Popen(["queuecumber", "worker", "start"], env=env) as worker,
    ):

        def children() -> set[int]:
            p = Path(f"/proc/{worker.pid}/task/{worker.pid}/children")
            return {int(pid) for pid in p.read_text().split()}

        try:
            sid = wait(
                lambda: db.execute(
                    "select id::text from worker_sessions where node='orphan' "
                    "and ready",
                ).fetchone(),
            )[0]
            before = children()
            assert len(before) == 4
            victim = min(before)
            os.kill(victim, 9)
            wait(lambda: len(children()) == 4 and victim not in children())
            assert not Path(f"/proc/{victim}").exists()
            after = children()
            assert len(before & after) == 3
        finally:
            worker.kill()
            worker.wait(timeout=4)
        wait(lambda: all(not Path(f"/proc/{pid}").exists() for pid in after))
        db.execute(
            "update worker_sessions set expires_at=clock_timestamp() where id=%s",
            (sid,),
        )
        assert not apply(db, "claim", session=sid, pool="workflow")


def test_ac202_auto_plan_and_start() -> None:
    """Preview uses the registered catalog and never opens a worker session."""
    env = dict(
        os.environ,
        QUEUECUMBER_CPU_LIMIT="1.5",
        QUEUECUMBER_MEMORY_LIMIT="1GiB",
        QUEUECUMBER_BUILD="probe",
        QUEUECUMBER_HTTP="127.0.0.1:0",
        NODE="sizing",
    )
    env.pop("QUEUECUMBER_POOLS", None)
    with connect() as db:
        plan = json.loads(
            subprocess.check_output(
                ["queuecumber", "worker", "plan", "--json"],
                env=env,
                timeout=10,
            ),
        )
        assert plan["resources"]["cpu"] <= 1.5
        assert plan["resources"]["memory_mib"] <= 1024
        slots = plan["capacity"]
        assert set(slots) == {"workflow", "isolated", "blocking_io", "async_io"}
        assert slots["async_io"] <= 3
        assert plan["pools"]["shared"] == {
            "processes": 1,
            "pools": {"workflow": 1, "async_io": slots["async_io"]},
        }
        explicit = json.loads(
            subprocess.check_output(
                ["queuecumber", "worker", "plan", "--json"],
                env=dict(env, QUEUECUMBER_POOLS="auto"),
                timeout=10,
            ),
        )
        assert explicit["pools"] == plan["pools"]
        assert not db.execute(
            "select 1 from worker_sessions where node='sizing'",
        ).fetchone()
        bad = dict(env, QUEUECUMBER_MEMORY_LIMIT="128MiB")
        rejected = subprocess.run(
            ["queuecumber", "worker", "plan", "--json"],
            env=bad,
            capture_output=True,
            check=False,
            timeout=10,
        )
        assert rejected.returncode
        assert b"insufficient memory" in rejected.stderr
        with subprocess.Popen(["queuecumber", "worker", "start"], env=env) as worker:
            try:
                actual = wait(
                    lambda: db.execute(
                        "select slots from worker_sessions "
                        "where node='sizing' and ready",
                    ).fetchone(),
                )
                assert actual[0] == slots
                children = Path(f"/proc/{worker.pid}/task/{worker.pid}/children")
                assert len(children.read_text().split()) == 3
            finally:
                worker.terminate()
                assert worker.wait(timeout=12) == 0
