"""Linux process ownership checks, run only in the disposable test container."""

import os
import subprocess
import time
from pathlib import Path

from tests.support.postgres import call as apply
from tests.support.postgres import connect


def wait(fn):
    deadline = time.monotonic() + 10
    while time.monotonic() < deadline:
        if result := fn():
            return result
        time.sleep(0.025)
    raise TimeoutError("child process barrier")


def test_ac206_parent_death_and_reaping():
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

        def children():
            p = Path(f"/proc/{worker.pid}/task/{worker.pid}/children")
            return {int(pid) for pid in p.read_text().split()}

        try:
            sid = wait(
                lambda: db.execute(
                    "select id::text from worker_sessions where node='orphan' and ready"
                ).fetchone()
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
