# SPDX-FileCopyrightText: Queuecumber contributors

"""AC-502. Read-only diagnostics under real contention in PostgreSQL 15."""

import shutil
import subprocess
import time
from concurrent.futures import ThreadPoolExecutor
from typing import TYPE_CHECKING
from uuid import uuid4

from tests.support.postgres import call, connect

if TYPE_CHECKING:
    import psycopg


def diagnostic(name: str) -> str:
    """Read the SQL embedded in the installed binary."""
    binary = shutil.which("queuecumber")
    assert binary
    return subprocess.check_output(  # noqa: S603 - Installed binary, fixed names.
        [binary, "db", "sql", name],
        text=True,
    )


def submit(c: psycopg.Connection) -> str:
    """Submit a workflow to the test journal."""
    return call(
        c,
        "start",
        namespace="cloud",
        tenant="db-check",
        run=str(uuid4()),
        key=str(uuid4()),
        workflow="cloud.prepare_snapshot.v1",
        input={"volume_id": "diagnostics"},
    )


def test_ac502_database_wait() -> None:
    query = diagnostic("queue-locks")
    with (
        connect() as holder,
        connect() as waiter,
        connect() as monitor,
        ThreadPoolExecutor(1) as pool,
    ):
        run = submit(holder)
        try:
            statement = "select run_id from runs where run_id=%s for update"
            pair = (waiter.info.backend_pid, holder.info.backend_pid)
            with holder.transaction():
                holder.execute(statement, (run,))
                task = pool.submit(waiter.execute, statement, (run,))
                deadline = time.monotonic() + 3
                while time.monotonic() < deadline:
                    rows = monitor.execute(query).fetchall()
                    if any(row[:2] == pair and row[-1] is not None for row in rows):
                        break
                    time.sleep(0.025)
                else:
                    raise AssertionError(rows)
            assert task.result(timeout=3).fetchone()
            assert not any(row[:2] == pair for row in monitor.execute(query))
        finally:
            call(holder, "cancel", run=run)


def test_ac502_admission_waits() -> None:
    query = diagnostic("queue-waits")
    with connect() as c:
        holder, waiter = submit(c), submit(c)
        try:
            c.execute(
                "update runs set resource_key=%s, lock_ticket=case when "
                "run_id=%s then 1 else 2 end where run_id in (%s,%s)",
                (holder, holder, holder, waiter),
            )

            def read() -> list[tuple[str, str, str]]:
                cur = c.execute(query)
                result = []
                while cur.nextset():
                    if cur.description:
                        result.extend(cur.fetchall())
                return [(r[2], str(r[3]), str(r[4])) for r in result]

            assert ("LOCK", waiter, holder) in read()
            c.execute(
                "update runs set resource_key=null,quota_name='test',"
                "quota_key=%s where run_id=%s",
                (holder, waiter),
            )
            c.execute("insert into quotas values('cloud','test',%s,1)", (holder,))
            c.execute(
                "insert into reservations values('cloud','test',%s,%s)",
                (holder, holder),
            )
            assert ("QUOTA", waiter, holder) in read()
            call(c, "cancel", run=holder)
            assert not any(row[1] == waiter for row in read())
        finally:
            call(c, "cancel", run=holder)
            call(c, "cancel", run=waiter)
