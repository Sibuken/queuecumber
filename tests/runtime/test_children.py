# SPDX-FileCopyrightText: Queuecumber contributors

"""Linux process ownership checks, run only in the disposable test container."""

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
