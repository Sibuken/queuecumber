# SPDX-FileCopyrightText: Queuecumber contributors

"""Exercise journal transactions, leases and recovery in PostgreSQL."""

import json
import os
import shutil
import subprocess
import time
from contextlib import contextmanager
from pathlib import Path
from typing import TYPE_CHECKING
from urllib.error import URLError
from urllib.request import urlopen
from uuid import uuid4

import psycopg
import pytest
from psycopg import sql
from sqlalchemy import text
from sqlalchemy.ext.asyncio import AsyncSession, create_async_engine

from examples.lab.fakecloud import FakeCloud, open_cloud
from examples.snapshot import (
    SnapshotRequest,
    app,
    check_effect,
    create_snapshot,
    prepare_snapshot,
)
from queuecumber import ActivityContext, Client, EffectAbsent
from tests.support.postgres import call, claim, connect, finish, race, session
from tests.support.queries import one

if TYPE_CHECKING:
    from collections.abc import Callable, Generator, Iterator

_JOURNAL_MIGRATIONS = [
    (1, "journal"),
    (2, "result_notify"),
    (4, "timer_lease_batches"),
    (5, "parent_completion"),
    (6, "retention_backlog"),
    (7, "retention_categories"),
    (8, "fifo_claim"),
    (9, "log_budget"),
    (10, "completion_writes"),
    (11, "retention_probes"),
    (12, "command_receipts"),
    (13, "workflow_signals"),
    (14, "subscriptions"),
    (15, "subscription_placement"),
    (16, "subscription_providers"),
    (17, "subscription_renewals"),
    (18, "subscription_starts"),
    (19, "operation_reads_and_subscription_policies"),
]


@pytest.fixture
def db() -> Iterator[psycopg.Connection]:
    """Open the test journal."""
    with connect() as c:
        yield c


def start(db: psycopg.Connection) -> str:
    """Submit work to the test deployment."""
    return call(
        db,
        "start",
        namespace="cloud",
        tenant="project-1",
        workflow="cloud.prepare_snapshot.v1",
        input={"volume_id": "vol-17"},
        key=str(uuid4()),
        run=str(uuid4()),
    )


def test_ac102_log_policy(db: psycopg.Connection) -> None:
    def migrate(env: dict[str, str] | None = None) -> int:
        return subprocess.run(
            ["queuecumber", "db", "migrate", "--schema-only"],
            env=env,
            check=False,
            timeout=10,
        ).returncode

    policy = "select log_max_bytes, log_high, log_low, logs from retention"
    original = db.execute(policy).fetchone()
    assert original
    settings = os.environ | {
        "QUEUECUMBER_LOG_MAX_SIZE": "16KiB",
        "QUEUECUMBER_LOG_EVICTION_HIGH": "80",
        "QUEUECUMBER_LOG_EVICTION_LOW": "60",
        "QUEUECUMBER_LOG_RETENTION": "24h",
    }
    try:
        assert migrate(settings) == 0
        assert migrate() == 0
        current = db.execute(policy).fetchone()
        assert current
        assert current[:3] == (16384, 80, 60)
        assert current[3].total_seconds() == 86400
        settings.update(
            QUEUECUMBER_LOG_MAX_SIZE="0",
            QUEUECUMBER_LOG_EVICTION_HIGH="60",
        )
        assert migrate(settings) != 0
        assert db.execute(policy).fetchone() == current
    finally:
        db.execute(
            "update retention set log_max_bytes=%s, log_high=%s, log_low=%s, logs=%s",
            original,
        )


def test_ac102(db: psycopg.Connection) -> None:
    assert db.info.server_version // 10000 == 15
    with db.transaction():
        db.execute("create table sentinel(x int)")
    subprocess.run(["queuecumber", "db", "migrate"], check=True, timeout=10)

    assert db.execute(
        "select to_regclass('queuecumber.manual_operations'), "
        "to_regnamespace('snapshot_example')",
    ).fetchone() == (None, None)
    history = (
        "select version,name,checksum from queuecumber.schema_migrations "
        "order by version"
    )
    rows = db.execute(history).fetchall()
    assert [(version, name) for version, name, _ in rows] == _JOURNAL_MIGRATIONS
    checksum = rows[0][2]
    db.execute("insert into sentinel values (42)")
    db.execute("update queuecumber.schema_migrations set checksum='0' where version=1")
    try:
        result = subprocess.run(
            ["queuecumber", "db", "migrate", "--schema-only"],
            check=False,
            timeout=10,
        )
        assert result.returncode
    finally:
        db.execute(
            "update queuecumber.schema_migrations set checksum=%s where version=1",
            (checksum,),
        )
    subprocess.run(["queuecumber", "db", "migrate"], check=True, timeout=10)
    assert db.execute(history).fetchall() == rows
    assert db.execute("select * from sentinel").fetchall() == [(42,)]
    db.execute("drop table sentinel")
    db.execute("update schema_version set version=99")
    try:
        assert (
            subprocess.run(
                ["queuecumber", "worker", "start"],
                check=False,
                timeout=8,
            ).returncode
            != 0
        )
        assert (
            subprocess.run(
                ["queuecumber", "db", "migrate"],
                check=False,
                timeout=10,
            ).returncode
            != 0
        )
        assert db.execute("select count(*) from worker_sessions").fetchone() == (0,)
    finally:
        db.execute("update schema_version set version=1")


async def test_ac103(db: psycopg.Connection) -> None:
    engine = create_async_engine(
        os.environ["QUEUECUMBER_LISTEN_DSN"].replace(
            "postgresql:",
            "postgresql+psycopg:",
        ),
    )
    client = Client(app, "cloud", "project-1", engine)
    req = SnapshotRequest("vol-17")
    db.execute("create table public.business(id text primary key)")
    async with AsyncSession(engine) as s:
        for commit in (False, True):
            await s.execute(text("insert into public.business values ('op')"))
            h = await client.start(
                prepare_snapshot,
                req,
                session=s,
                idempotency_key="op",
            )
            with pytest.raises(TypeError):
                await client.start(create_snapshot, req, session=s)
            assert db.execute("select count(*) from commands").fetchone() == (0,)
            if commit:
                await s.commit()
            else:
                await s.rollback()
                assert db.execute("select count(*) from runs").fetchone() == (0,)
                assert db.execute("select count(*) from business").fetchone() == (0,)
    assert (
        await client.start(prepare_snapshot, req, idempotency_key="op")
    ).run_id == h.run_id
    with pytest.raises(Exception, match="key conflict"):
        await client.start(
            prepare_snapshot,
            SnapshotRequest("other"),
            idempotency_key="op",
        )
    assert db.execute("select count(*) from commands").fetchone() == (1,)
    assert db.execute("select count(*) from business").fetchone() == (1,)
    await engine.dispose()
    call(db, "cancel", run=h.run_id)


async def test_ac103_start_many(db: psycopg.Connection) -> None:
    engine = create_async_engine(
        os.environ["QUEUECUMBER_LISTEN_DSN"].replace(
            "postgresql:",
            "postgresql+psycopg:",
        ),
    )
    client = Client(app, "cloud", "batch-client", engine)
    requests = [SnapshotRequest("vol-2"), SnapshotRequest("vol-1")]
    keys = ["two", "one"]
    try:
        async with AsyncSession(engine) as tx:
            await client.start_many(
                prepare_snapshot,
                requests,
                session=tx,
                idempotency_keys=keys,
                workflow_ids=["vol-2", "vol-1"],
            )
            assert db.execute(
                "select count(*) from runs where tenant='batch-client'",
            ).fetchone() == (0,)
            await tx.rollback()
        handles = await client.start_many(
            prepare_snapshot,
            requests,
            idempotency_keys=keys,
            workflow_ids=["vol-2", "vol-1"],
        )
        assert handles[0].run_id != handles[1].run_id
        for req, key, handle in zip(requests, keys, handles, strict=True):
            found = await client.get_active_run(workflow_id=req.volume_id)
            assert found is not None
            assert found.run_id == handle.run_id
            retry = await client.start(
                prepare_snapshot,
                req,
                idempotency_key=key,
                workflow_id=req.volume_id,
            )
            assert retry.run_id == handle.run_id
        with pytest.raises(Exception, match="key conflict"):
            await client.start_many(
                prepare_snapshot,
                requests,
                idempotency_keys=["new", "two"],
            )
        assert db.execute(
            "select count(*) from commands join runs using(run_id) "
            "where runs.tenant='batch-client'",
        ).fetchone() == (2,)
        for handle in handles:
            call(db, "cancel", run=handle.run_id)
    finally:
        await engine.dispose()


def test_ac104(db: psycopg.Connection) -> None:
    start(db)
    a, b = session(db), session(db)
    jobs = race(lambda c: claim(c, a), lambda c: claim(c, b))
    (first,) = [j for j in jobs if j]
    t = first["token"]
    assert call(db, "renew", session=first["session"], token=t)
    db.execute(
        "update attempts set lease_until=clock_timestamp() where attempt_id=%s",
        (t["attempt_id"],),
    )
    assert not call(db, "renew", session=first["session"], token=t)
    call(db, "tick")
    second = claim(db, b if first["session"] == a else a)
    assert second["token"]["epoch"] == 2
    assert finish(db, first, success="bad")["status"] == "STALE"
    assert (
        finish(
            db,
            dict(second, token=dict(second["token"], tenant_id="other")),
            success="bad",
        )["status"]
        == "STALE"
    )
    assert finish(db, second, success="ok")["status"] == "COMMITTED"
    assert finish(db, second, success="ok")["status"] == "DUPLICATE"
    assert finish(db, second, success="other")["status"] == "CONFLICT"
    assert db.execute(
        "select count(*) from history where run_id=%s",
        (t["run_id"],),
    ).fetchone() == (2,)


def activity() -> dict:
    """Drive the next scheduled activity."""
    return {
        "handler": "cloud.create_snapshot.v1",
        "input": {"volume_id": "vol-17"},
        "step_id": "s1",
    }


def test_ac104_finish_races_log_insert(db: psycopg.Connection) -> None:
    """Both transactions must commit without losing the log or the result."""
    run = start(db)
    job = claim(db, session(db))
    attempt = job["token"]["attempt_id"]

    def log(writer: psycopg.Connection) -> None:
        writer.execute(
            "insert into log_buffers(attempt_id,entries) values(%s,'[]')",
            (attempt,),
        )

    reply, _ = race(lambda c: finish(c, job, success=42), log)
    assert reply == {"status": "COMMITTED", "revision": 2}
    assert db.execute(
        "select a.state,a.ended_at is not null,a.ack,b.entries "
        "from attempts a join log_buffers b using(attempt_id) where a.run_id=%s",
        (run,),
    ).fetchone() == ("DONE", True, reply, [])


def test_ac104_finish_respects_lease_writer(db: psycopg.Connection) -> None:
    """A concurrent lease change must still fence completion."""
    start(db)
    sid = session(db)
    job = claim(db, sid)
    with connect() as writer, writer.transaction(), db.transaction():
        writer.execute(
            "update attempts set lease_until=clock_timestamp() where attempt_id=%s",
            (job["token"]["attempt_id"],),
        )
        db.execute("set local lock_timeout='200ms'")
        with pytest.raises(psycopg.errors.LockNotAvailable), db.transaction():
            finish(db, job, success="late")
    assert finish(db, job, success="late")["status"] == "STALE"
    call(db, "tick")
    assert finish(db, claim(db, sid), success=42)["status"] == "COMMITTED"


def test_ac104_duplicate_finish_race(db: psycopg.Connection) -> None:
    run = start(db)
    job = claim(db, session(db))
    replies = race(*(lambda c: finish(c, job, success=42) for _ in range(4)))
    assert sorted(r["status"] for r in replies) == ["COMMITTED"] + ["DUPLICATE"] * 3
    assert {r["revision"] for r in replies} == {2}
    assert finish(db, job, success=43)["status"] == "CONFLICT"
    assert one(db, "select count(*) from history where run_id=%s", run) == 2


def test_ac104_requeue_wakes_released_slot(db: psycopg.Connection) -> None:
    """A revision conflict must wake even the worker that just freed its slot."""
    run = start(db)
    sid = session(db)
    job = claim(db, sid)
    db.execute("select emit(%s,'{}')", (run,))
    db.execute(
        "update worker_sessions set slots='{\"workflow\":1}',ready=true where id=%s",
        (sid,),
    )
    with connect() as observer:
        channel = "qc_" + sid.replace("-", "")
        observer.execute(sql.SQL("listen {}").format(sql.Identifier(channel)))
        assert finish(db, job, success=42)["status"] == "REVISION_CONFLICT"
        assert next(observer.notifies(timeout=1)).channel == channel
    assert finish(db, claim(db, sid), success=42)["status"] == "COMMITTED"
    db.execute("update worker_sessions set ready=false where id=%s", (sid,))


def test_ac104_revision(db: psycopg.Connection) -> None:
    start(db)
    sid = session(db)
    j = claim(db, sid)
    db.execute('select emit(%s,\'{"event":"Wake"}\')', (j["token"]["run_id"],))
    assert finish(db, j, success="wrong")["status"] == "REVISION_CONFLICT"
    assert claim(db, sid)["base"] == 2
    call(db, "cancel", run=j["token"]["run_id"])


def test_ac109(db: psycopg.Connection) -> None:
    r = start(db)
    sid = session(db)
    finish(
        db,
        claim(db, sid),
        command={"kind": "sleep", "duration_ms": 60000, "step_id": "s1"},
    )
    call(db, "tick")
    assert not claim(db, sid)
    db.execute("update timers set due_at=clock_timestamp() where run_id=%s", (r,))
    race(lambda c: call(c, "tick"), lambda c: call(c, "tick"))
    assert db.execute(
        "select count(*) from history where run_id=%s and data->>'event'='TimerFired'",
        (r,),
    ).fetchone() == (1,)
    finish(db, claim(db, sid), success="done")


@pytest.mark.parametrize(
    ("work", "locked"),
    [("timer", table) for table in ("runs", "steps", "workflow_step", "timers", None)]
    + [("lease", table) for table in ("runs", "steps", "commands", "attempts", None)],
)
def test_tick_batch(
    db: psycopg.Connection,
    work: str,
    locked: str | None,
) -> None:
    sid = session(db)
    runs: list[str] = []

    def ready() -> list[str]:
        rows = db.execute(
            "select run_id::text from commands where run_id=any(%s::uuid[]) "
            "and state='READY' order by run_id",
            (runs,),
        )
        return [row[0] for row in rows]

    try:
        for _ in range(17):
            runs.append(start(db))
            job = claim(db, sid)
            assert job["token"]["run_id"] == runs[-1]
            if work == "timer":
                finish(
                    db,
                    job,
                    command={"kind": "sleep", "duration_ms": 60000, "step_id": "s1"},
                )
        runs.sort()
        db.execute(
            "update timers set due_at=now() where run_id=any(%s::uuid[])"
            if work == "timer"
            else "update attempts set lease_until=now() where run_id=any(%s::uuid[])",
            (runs,),
        )
        with connect() as blocker, blocker.transaction():
            if locked == "workflow_step":
                blocker.execute(
                    "select run_id from steps where run_id=any(%s::uuid[]) "
                    "and step_id='' for update",
                    (runs[:16],),
                )
            elif locked:
                blocker.execute(
                    sql.SQL(
                        "select run_id from {} where run_id=any(%s::uuid[]) for update",
                    ).format(sql.Identifier(locked)),
                    (runs[:16],),
                )
            with db.transaction():
                db.execute("set local lock_timeout='500ms'")
                delay = call(db, "tick")
                if locked and locked != "runs":
                    # A busy step, command, attempt or timer must not leave
                    # the skipped run locked until the maintenance commit.
                    unlocked = blocker.execute(
                        "select run_id from runs where run_id=any(%s::uuid[]) "
                        "for update skip locked",
                        (runs[:16],),
                    )
                    assert unlocked.rowcount == 16
            assert ready() == (runs[16:] if locked else runs[:16])
            if locked:
                assert 1 < delay <= 25
                assert call(db, "delay", session=sid, free=[]) == 1
            else:
                assert delay == 1

        call(db, "tick")
        assert ready() == runs
        call(db, "tick")
        assert ready() == runs
        rows = db.execute(
            "select run_id::text from history where run_id=any(%s::uuid[]) "
            "and data->>'event'='TimerFired' order by run_id"
            if work == "timer"
            else "select run_id::text from attempts where run_id=any(%s::uuid[]) "
            "and state='LOST' order by run_id",
            (runs,),
        )
        assert [row[0] for row in rows] == runs
    finally:
        for run in runs:
            call(db, "cancel", run=run)


def test_tick_renew_in_flight(db: psycopg.Connection) -> None:
    sid = session(db)
    run = start(db)
    job = claim(db, sid)
    with connect() as worker, worker.transaction():
        expires = one(
            db,
            "update attempts set lease_until=clock_timestamp()+interval '500 ms' "
            "where run_id=%s returning lease_until",
            run,
        )
        assert call(worker, "renew", session=sid, token=job["token"])
        # Only the old deadline is visible until the renewal commits.
        db.execute("select pg_sleep_until(%s)", (expires,))
        assert 1 < call(db, "tick") <= 25
    call(db, "tick")
    assert finish(db, job, success="ok")["status"] == "COMMITTED"


def test_tick_cancel_in_flight(db: psycopg.Connection) -> None:
    sid = session(db)
    run = start(db)
    finish(
        db,
        claim(db, sid),
        command={"kind": "sleep", "duration_ms": 0, "step_id": "s1"},
    )
    with connect() as other, other.transaction():
        assert call(other, "cancel", run=run)
        assert 1 < call(db, "tick") <= 25
    call(db, "tick")
    assert one(db, "select state from timers where run_id=%s", run) == "CANCELLED"
    assert not claim(db, sid)


def test_ac110(db: psycopg.Connection) -> None:
    r = start(db)
    a = session(db)
    finish(db, claim(db, a), command=activity())
    job = claim(db, a, "async_io")
    with db.transaction(force_rollback=True):
        finish(db, job, success="snap")
    assert not claim(db, a)
    finish(db, job, unknown="NETWORK")
    assert db.execute("select status from runs where run_id=%s", (r,)).fetchone() == (
        "NEEDS_REVIEW",
    )
    decision = {
        "run": r,
        "step": "s1",
        "decision": str(uuid4()),
        "revision": 3,
        "value": "snap",
        "namespace": "cloud",
        "tenant": "project-1",
    }
    assert call(db, "resolve", **decision)
    assert call(db, "resolve", **decision)
    assert db.execute(
        "select count(*) from history where run_id=%s and data->>'event'='Resolved'",
        (r,),
    ).fetchone() == (1,)
    finish(db, claim(db, a), success="snap")


def schedule(db: psycopg.Connection, name: str) -> tuple[str, str]:
    """Install a test schedule."""
    r = start(db)
    sid = session(db)
    finish(db, claim(db, sid), command=dict(activity(), handler=name))
    return r, sid


@pytest.mark.parametrize("final", ["success", "failure"])
def test_ac110_retry(db: psycopg.Connection, *, final: str) -> None:
    r, a = schedule(db, "cloud.safe.v1")
    first = claim(db, a, "async_io")
    finish(db, first, failure="TEMPORARY", retryable=True)
    b = session(db)
    db.execute("update worker_sessions set active=false where id=%s", (a,))
    assert not claim(db, b, "async_io")
    assert db.execute(
        "select state from steps where run_id=%s and step_id='s1'",
        (r,),
    ).fetchone() == ("RETRY_WAIT",)
    due = one(db, "select due_at from commands where run_id=%s and state='READY'", r)
    db.execute(
        "select pg_sleep(greatest(0,extract(epoch from %s-clock_timestamp())))",
        (due,),
    )
    second = claim(db, b, "async_io")
    assert first["effect"] == second["effect"]
    assert second["number"] == 2
    assert first["token"]["attempt_id"] != second["token"]["attempt_id"]
    assert (
        finish(
            db,
            second,
            **(
                {final: "snap"}
                if final == "success"
                else {"failure": "TEMPORARY", "retryable": True}
            ),
        )["status"]
        == "COMMITTED"
    )
    assert not claim(db, b, "async_io")
    last = claim(db, b)
    assert last["history"][-1]["event"] == (
        "ActivitySucceeded" if final == "success" else "ActivityFailed"
    )
    finish(db, last, **{final: "result"})


@pytest.mark.parametrize("proof", ["present", "absent", "inconclusive"])
def test_ac110_reconcile(db: psycopg.Connection, proof: str) -> None:
    r, a = schedule(db, "cloud.checked.v1")
    job = claim(db, a, "async_io")
    finish(db, job, unknown="disconnect")
    check = claim(db, a, "async_io")
    assert check["reconcile"]
    assert check["effect"] == job["effect"]
    assert check["token"]["step_id"] != "s1"
    if proof == "present":
        finish(db, check, success="snap")
    elif proof == "absent":
        finish(db, check, failure="EFFECT_ABSENT")
        assert not claim(db, a, "async_io")
        db.execute(
            "update commands set due_at=clock_timestamp() where run_id=%s and "
            "state='READY'",
            (r,),
        )
        retry = claim(db, a, "async_io")
        assert retry["effect"] == job["effect"]
        assert not retry["reconcile"]
        finish(db, retry, success="snap")
    else:
        finish(db, check, unknown="NETWORK")
        db.execute(
            "update commands set due_at=clock_timestamp() where run_id=%s and "
            "state='READY'",
            (r,),
        )
        last = claim(db, a, "async_io")
        assert last["reconcile"]
        finish(db, last, failure="timeout")
        assert not claim(db, a, "async_io")
        assert db.execute(
            "select status from runs where run_id=%s",
            (r,),
        ).fetchone() == ("NEEDS_REVIEW",)
        return
    assert not claim(db, a, "async_io")
    finish(db, claim(db, a), success="snap")


def test_tick_expired_reconciliation(db: psycopg.Connection) -> None:
    run, sid = schedule(db, "cloud.checked.v1")
    finish(db, claim(db, sid, "async_io"), unknown="disconnect")
    finish(db, claim(db, sid, "async_io"), unknown="NETWORK")
    db.execute(
        "update commands set due_at=now() where run_id=%s and state='READY'",
        (run,),
    )
    last = claim(db, sid, "async_io")
    assert last["reconcile"]
    db.execute(
        "update attempts set lease_until=now() where attempt_id=%s",
        (last["token"]["attempt_id"],),
    )
    with connect() as other, other.transaction(), db.transaction():
        other.execute(
            "select run_id from steps where run_id=%s and step_id='s1' for update",
            (run,),
        )
        db.execute("set local lock_timeout='500ms'")
        assert 1 < call(db, "tick") <= 25
        assert one(db, "select status from runs where run_id=%s", run) == "RUNNING"
    call(db, "tick")
    assert one(db, "select status from runs where run_id=%s", run) == "NEEDS_REVIEW"


@pytest.mark.parametrize("winner", ["cancel", "claim"])
def test_ac110_cancel_barrier(db: psycopg.Connection, winner: str) -> None:
    r, s = schedule(db, "cloud.unsafe.v1")
    j = None
    with connect() as other, db.transaction():
        if winner == "cancel":
            call(db, "cancel", run=r)
            assert not claim(other, s, "async_io")
        else:
            j = claim(db, s, "async_io")
            assert not claim(other, s, "async_io")
    if winner == "claim":
        assert j is not None
        call(db, "cancel", run=r)
        finish(db, j, unknown="disconnect")
    assert not claim(db, s, "async_io")
    assert one(db, "select status from runs where run_id=%s", r) == (
        "CANCELLED" if winner == "cancel" else "NEEDS_REVIEW"
    )


def test_ac104_generation(db: psycopg.Connection) -> None:
    start(db)
    sid = session(db)
    with db.transaction(force_rollback=True):
        db.execute("update deployments set generation=generation+1,build='next'")
        assert claim(db, sid) is None
    j = claim(db, sid)
    assert j["token"]["epoch"] == 1
    with db.transaction(force_rollback=True):
        db.execute("update deployments set generation=generation+1,build='next'")
        assert finish(db, j, success="ok")["status"] == "COMMITTED"
    assert finish(db, j, success="ok")["status"] == "COMMITTED"


def wait_for[T](predicate: Callable[[], T | None], seconds: float = 4) -> T:
    """Poll until the expected state is visible."""
    end = time.monotonic() + seconds
    while time.monotonic() < end:
        if result := predicate():
            return result
        time.sleep(0.025)
    msg = "barrier"
    raise TimeoutError(msg)


def test_ac105_reconnect_capacity_earlier_timer(db: psycopg.Connection) -> None:
    # Fixed marker shared with the isolated worker container.
    gate = Path("/tmp/disconnect")  # noqa: S108
    cloud = FakeCloud()
    cloud.request("reset", hold=True)
    env = dict(
        os.environ,
        QC_TEST="1",
        NODE="listen-test",
        # Keep the second activity queued while the same process serves timers.
        QUEUECUMBER_POOLS='{"shared":{"processes":1,"pools":{"workflow":1,"async_io":1}}}',
        QUEUECUMBER_LISTEN_DSN=os.environ["QUEUECUMBER_LISTEN_DSN"]
        + "?application_name=ac105",
    )

    def ready() -> int:
        try:
            with urlopen("http://127.0.0.1:8080/readyz", timeout=1) as response:
                return response.status == 200
        except URLError:
            return False

    def listener() -> tuple | None:
        return db.execute(
            "select pid from pg_stat_activity where application_name='ac105' "
            "and state='idle' and query like '%LISTEN queuecumber_ready'",
        ).fetchone()

    def state(r: str, step: str) -> tuple | None:
        return db.execute(
            "select state from steps where run_id=%s and step_id=%s",
            (r, step),
        ).fetchone()

    gate.unlink(missing_ok=True)
    # Stage a distant timer before starting the background scheduler.
    sid = session(db)
    long = start(db)
    finish(
        db,
        claim(db, sid),
        command={"kind": "sleep", "duration_ms": 60000, "step_id": "s1"},
    )
    with subprocess.Popen(["queuecumber", "worker", "start"], env=env) as worker:
        try:
            wait_for(
                lambda: db.execute(
                    "select 1 from worker_sessions where node='listen-test'",
                ).fetchone(),
            )
            # Process registration precedes executor warmup. Inject the failure
            # only once all pools are ready and LISTEN has actually completed.
            wait_for(ready, 30)
            pid = wait_for(listener)[0]
            gate.touch()
            assert one(db, "select pg_terminate_backend(%s,2000)", pid)
            wait_for(lambda: not listener())
            first = start(db)
            gate.unlink()
            wait_for(listener)
            wait_for(lambda: cloud.request("stats")["create_calls"] == 1, 3)
            second = start(db)
            wait_for(lambda: state(second, "s1") == ("READY",), 2)
            assert db.execute(
                "select count(*) from attempts where run_id=%s and step_id='s1'",
                (second,),
            ).fetchone() == (0,)
            assert state(first, "s1") == ("RUNNING",)
            # Changing the next wake-up must preempt the five-second safety scan.
            with db.transaction():
                early = start(db)
                finish(
                    db,
                    claim(db, sid),
                    command={"kind": "sleep", "duration_ms": 200, "step_id": "s1"},
                )
            wait_for(
                lambda: (
                    db.execute(
                        "select status from runs where run_id=%s",
                        (early,),
                    ).fetchone()
                    == ("NON_DETERMINISTIC",)
                ),
                2,
            )
            assert db.execute(
                "select data->'details'->>'seq' from history where run_id=%s "
                "and data->>'event'='Divergence'",
                (early,),
            ).fetchone() == ("2",)
            wait_for(lambda: state(early, "s1") == ("DONE",), 2)
            assert state(long, "s1") == ("WAITING",)
            cloud.request("release")
            wait_for(lambda: cloud.request("stats")["create_calls"] == 2)
            wait_for(lambda: state(second, "s1") == ("DONE",))
            for r in (first, second, long):
                call(db, "cancel", run=r)
        finally:
            gate.unlink(missing_ok=True)
            cloud.request("release")
            worker.terminate()
            worker.wait(timeout=8)
    assert worker.returncode == 0
    assert db.execute(
        "select status from runs where run_id=%s",
        (early,),
    ).fetchone() == ("NON_DETERMINISTIC",)


def test_ac110_before_send(db: psycopg.Connection) -> None:
    r, a = schedule(db, "cloud.unsafe.v1")
    j = claim(db, a, "async_io")
    assert finish(db, j, not_sent=True)["status"] == "COMMITTED"
    assert finish(db, j, not_sent=True)["status"] == "DUPLICATE"
    next_job = claim(db, session(db), "async_io")
    assert next_job["number"] == 1
    assert next_job["token"]["epoch"] == 2
    assert next_job["effect"] == j["effect"]
    finish(db, next_job, success="snap")
    finish(db, claim(db, a), success="snap")
    assert db.execute(
        "select count(*) from history where run_id=%s and "
        "data->>'event'='ActivitySucceeded'",
        (r,),
    ).fetchone() == (1,)


def test_ac104_expiry_vs_finish_and_signal(db: psycopg.Connection) -> None:
    r, a = schedule(db, "cloud.safe.v1")
    job = claim(db, a, "async_io")
    with db.transaction():
        db.execute("select run_id from runs where run_id=%s for update", (r,))
        db.execute(
            "update attempts set lease_until=clock_timestamp() where attempt_id=%s",
            (job["token"]["attempt_id"],),
        )
    outcome, _ = race(
        lambda c: finish(c, job, success="late"),
        lambda c: call(c, "tick"),
    )
    assert outcome["status"] == "STALE"
    # SKIP LOCKED may defer recovery while the stale finisher holds the run.
    if db.execute(
        "select state from attempts where attempt_id=%s",
        (job["token"]["attempt_id"],),
    ).fetchone() == ("RUNNING",):
        assert call(db, "delay", session=a, free=[]) == 1
        call(db, "tick")
    assert db.execute(
        "select state from attempts where attempt_id=%s",
        (job["token"]["attempt_id"],),
    ).fetchone() == ("LOST",)
    assert db.execute(
        "select count(*) from commands where run_id=%s and state='READY'",
        (r,),
    ).fetchone() == (1,)
    db.execute(
        "update commands set due_at=clock_timestamp() where run_id=%s and "
        "state='READY'",
        (r,),
    )
    retry = claim(db, a, "async_io")
    db.execute('select emit(%s,\'{"event":"Wake"}\')', (r,))
    assert finish(db, retry, success="good")["status"] == "COMMITTED"
    finish(db, claim(db, a), success="good")


def test_ac110_bad_decision(db: psycopg.Connection) -> None:
    r, a = schedule(db, "cloud.unsafe.v1")
    finish(db, claim(db, a, "async_io"), unknown="lost")
    request = {
        "run": r,
        "step": "s1",
        "decision": str(uuid4()),
        "revision": 3,
        "value": "snap",
        "namespace": "cloud",
        "tenant": "project-1",
    }
    for diff in ({"revision": 1}, {"decision": None}, {"tenant": "other"}):
        with pytest.raises(psycopg.Error):
            call(db, "resolve", **(request | diff))
    assert call(db, "resolve", **request)
    with pytest.raises(psycopg.Error):
        call(db, "resolve", **(request | {"value": "other"}))
    assert db.execute(
        "select count(*) from history where run_id=%s and data->>'event'='Resolved'",
        (r,),
    ).fetchone() == (1,)
    finish(db, claim(db, a), success="snap")


async def test_ac110_provider_evidence() -> None:
    async with open_cloud() as cloud:
        cloud.request("reset")
        ctx = ActivityContext(cloud, "run", "s1", "attempt", "effect", 0)
        req = SnapshotRequest("vol-17")
        with pytest.raises(EffectAbsent):
            await check_effect(ctx, req)
        await cloud.create_snapshot(req.volume_id)
        assert await check_effect(ctx, req) == "snap-42"
        assert cloud.request("stats")["create_calls"] == 1


def test_ac102_native_installation(db: psycopg.Connection, tmp_path: Path) -> None:
    """Race fresh installs, reject partial catalogs and preserve application history."""
    binary = shutil.which("queuecumber")
    assert binary
    name = "installation_" + uuid4().hex
    dsn = os.environ["QUEUECUMBER_LISTEN_DSN"].rsplit("/", 1)[0] + "/" + name
    filename = tmp_path / "catalog.json"
    manifest = json.loads(
        subprocess.check_output(  # noqa: S603 - Installed binary, fixed args.
            [binary, "catalog", "export"],
            timeout=10,
        ),
    )
    env = {
        "PATH": str(tmp_path),
        "QUEUECUMBER_LISTEN_DSN": dsn,
        "QUEUECUMBER_CATALOG_FILE": str(filename),
    }

    def migrate(_connection: psycopg.Connection | None = None) -> int:
        return subprocess.run(  # noqa: S603 - Installed binary, fixed args.
            [binary, "db", "migrate"],
            env=env,
            check=False,
            timeout=15,
        ).returncode

    db.execute(sql.SQL("create database {}").format(sql.Identifier(name)))
    try:
        with psycopg.connect(dsn, autocommit=True) as isolated:
            isolated.execute("create table public.alembic_version(version_num text)")
            isolated.execute("insert into public.alembic_version values ('app')")
            invalid = manifest | {"rates": {"bad": {"rate": 0, "burst": 1}}}
            filename.write_text(json.dumps(invalid))
            assert migrate() != 0
            assert isolated.execute(
                "select to_regnamespace('queuecumber')",
            ).fetchone() == (None,)
            filename.write_text(json.dumps(manifest))
            assert race(migrate, migrate, migrate) == [0, 0, 0]
            filename.unlink()
            subprocess.run(  # noqa: S603 - Installed binary, fixed args.
                [binary, "db", "migrate", "--schema-only"],
                env=env,
                check=True,
                timeout=10,
            )
            migrations = isolated.execute(
                "select version, name from queuecumber.schema_migrations "
                "order by version",
            ).fetchall()
            assert migrations == _JOURNAL_MIGRATIONS
            assert isolated.execute(
                "select * from public.alembic_version",
            ).fetchall() == [("app",)]
            assert isolated.execute(
                "select count(*) from queuecumber.catalog",
            ).fetchone() == (len(manifest["handlers"]),)
    finally:
        db.execute(sql.SQL("drop database {}").format(sql.Identifier(name)))


@contextmanager
def _old_journal(
    db: psycopg.Connection,
    through: int,
) -> Generator[tuple[psycopg.Connection, str]]:
    """Install a historical migration prefix in a disposable database."""
    name = "upgrade_" + uuid4().hex
    dsn = os.environ["QUEUECUMBER_LISTEN_DSN"].rsplit("/", 1)[0] + "/" + name
    migrations = Path(__file__).parents[2] / "crates/queuecumber-postgres/migrations"
    history = db.execute(
        "select version, name, applied_on, checksum from queuecumber.schema_migrations "
        "where version <= %s order by version",
        (through,),
    ).fetchall()
    db.execute(sql.SQL("create database {}").format(sql.Identifier(name)))
    try:
        with psycopg.connect(dsn, autocommit=True) as isolated:
            isolated.execute("create schema queuecumber")
            isolated.execute("set search_path=queuecumber,pg_catalog")
            isolated.execute(
                "create table schema_migrations(version int primary key, "
                "name varchar(255), applied_on varchar(255), checksum varchar(255))",
            )
            for version, migration, applied, checksum in history:
                path = migrations / f"V{version}__{migration}.sql"
                isolated.execute(path.read_bytes())
                isolated.execute(
                    "insert into schema_migrations values (%s,%s,%s,%s)",
                    (version, migration, applied, checksum),
                )

            yield isolated, dsn
    finally:
        db.execute(sql.SQL("drop database {}").format(sql.Identifier(name)))


def test_ac102_parent_upgrade(db: psycopg.Connection) -> None:
    """Deliver the last child under V4, then repair the stranded parent once."""
    with _old_journal(db, 4) as (isolated, dsn):
        isolated.execute(
            """
            do $$
            declare p uuid := gen_random_uuid(); c uuid := gen_random_uuid();
            begin
                insert into catalog(name, registration_id, definition)
                values ('flow', 'v1',
                        '{"kind":"workflow","registration":"v1","version":"1"}');
                insert into runs(run_id, namespace, tenant, workflow, input,
                                 status, closing)
                values (p, 'cloud', 't', 'flow', '{}', 'WAITING', '{"success":42}');
                insert into steps(run_id, step_id, state)
                values (p, 'undo', 'WAITING');
                insert into compensations(run_id, step_id) values (p, 'undo');
                insert into runs(run_id, namespace, tenant, workflow, input,
                                 status, closed_at)
                values (c, 'cloud', 't', 'flow', '{}', 'SUCCEEDED', now());
                insert into children(parent, path, child) values (p, 'child', c);
                perform deliver(p);
            end$$;
            """,
        )
        assert isolated.execute(
            "select status, outcome is not null from runs "
            "join children on run_id=parent",
        ).fetchall() == [("WAITING", True)]
        for _ in range(2):
            subprocess.run(
                ["queuecumber", "db", "migrate", "--schema-only"],
                env={**os.environ, "QUEUECUMBER_LISTEN_DSN": dsn},
                check=True,
                timeout=10,
            )
            versions = isolated.execute(
                "select version, name from schema_migrations order by version",
            ).fetchall()
            assert versions == _JOURNAL_MIGRATIONS
            assert isolated.execute(
                "select status, result, state, data->>'event' from runs "
                "join compensations using(run_id) join history using(run_id) "
                "order by seq",
            ).fetchall() == [
                ("SUCCEEDED", 42, "DISMISSED", "ChildSucceeded"),
                ("SUCCEEDED", 42, "DISMISSED", "WorkflowSucceeded"),
            ]


def test_ac102_completion_upgrade(db: psycopg.Connection) -> None:
    """Replay a V9 result and finish an outstanding claim after upgrading."""
    with _old_journal(db, 9) as (journal, dsn):
        journal.execute(
            """insert into catalog(name, registration_id, definition)
            values ('cloud.prepare_snapshot.v1','v1',
              '{"kind":"workflow","pool":"workflow","registration":"v1"}')""",
        )
        sid = session(journal)
        start(journal)
        old = claim(journal, sid)
        assert finish(journal, old, success=1)["status"] == "COMMITTED"
        start(journal)
        pending = claim(journal, sid)
        subprocess.run(
            ["queuecumber", "db", "migrate", "--schema-only"],
            env={**os.environ, "QUEUECUMBER_LISTEN_DSN": dsn},
            check=True,
            timeout=10,
        )
        assert finish(journal, pending, success=1)["status"] == "COMMITTED"
        for job, legacy in ((old, True), (pending, False)):
            assert journal.execute(
                "select token, message->'token', state, ended_at is not null "
                "from attempts where attempt_id=%s",
                (job["token"]["attempt_id"],),
            ).fetchone() == (
                job["token"],
                job["token"] if legacy else None,
                "DONE",
                True,
            )
            assert finish(journal, job, success=1) == {
                "status": "DUPLICATE",
                "revision": 2,
            }
            assert finish(journal, job, success=2)["status"] == "CONFLICT"
            forged = job | {"token": job["token"] | {"tenant_id": "other"}}
            assert finish(journal, forged, success=1)["status"] == "STALE"
            other = job | {"session": str(uuid4())}
            assert finish(journal, other, success=1)["status"] == "STALE"


def test_ac102_receipt_upgrade(db: psycopg.Connection) -> None:
    """Keep live keys and recovery fingerprints across the V11 upgrade."""
    with _old_journal(db, 11) as (journal, dsn):
        journal.execute(
            """insert into audit(decision,actor,reason,request_hashes,status,response)
            values(gen_random_uuid(),'operator','private','{"retry":"abcd"}',202,
                   '{"receipt_id":"accepted"}'),
                  (gen_random_uuid(),'operator','expired',null,null,null)""",
        )
        journal.execute(
            """insert into audit(decision,request)
            values(gen_random_uuid(),'{"step":"s1","reason":"private"}')""",
        )
        subprocess.run(
            ["queuecumber", "db", "migrate", "--schema-only"],
            env={**os.environ, "QUEUECUMBER_LISTEN_DSN": dsn},
            check=True,
            timeout=10,
        )
        assert journal.execute(
            """select request_hashes,status,response,
                decision_hash=sha256(convert_to('{"step": "s1"}','UTF8'))
            from command_receipts order by status""",
        ).fetchall() == [
            ({"retry": "abcd"}, 202, {"receipt_id": "accepted"}, None),
            (None, None, None, True),
        ]
        assert not journal.execute(
            """select column_name from information_schema.columns
            where table_schema='queuecumber' and (
              (table_name='command_receipts' and
                column_name in ('actor','reason','request','outcome'))
              or (table_name='retention' and column_name='audit_ttl'))""",
        ).fetchall()


def test_ac104_completion_writes(db: psycopg.Connection) -> None:
    """A normal activity and resume update each claimed attempt only once."""
    with db.transaction(force_rollback=True):
        sid = session(db)
        run = start(db)
        assert finish(db, claim(db, sid), command=activity())["revision"] == 2
        job = claim(db, sid, "async_io")
        assert finish(db, job, success="ok")["revision"] == 3
        assert finish(db, claim(db, sid), success="done")["revision"] == 4
        assert db.execute(
            "select seq,data->>'event' from history where run_id=%s order by seq",
            (run,),
        ).fetchall() == [
            (1, "WorkflowStarted"),
            (2, "CommandRecorded"),
            (3, "ActivitySucceeded"),
            (4, "WorkflowSucceeded"),
        ]
        updates = dict(
            db.execute(
                "select relname, n_tup_upd from pg_stat_xact_user_tables "
                "where schemaname='queuecumber'",
            ),
        )
        assert updates["attempts"] == 3
        assert updates["runs"] <= 7
        assert updates["steps"] <= 9


@pytest.mark.parametrize(
    ("zone", "success", "failure"),
    [
        ("UTC", "7 days", "30 days"),
        ("Etc/UTC", "30 days", "7 days"),
        ("UTC", "1 month", "1 month"),
        ("America/New_York", "2 days", "1 day"),
    ],
)
def test_ac603_retention_probe(
    db: psycopg.Connection,
    zone: str,
    success: str,
    failure: str,
) -> None:
    """Keep the original lag and cleanup cutoffs for each retention policy."""
    with db.transaction(force_rollback=True):
        db.execute("select set_config('TimeZone', %s, true)", (zone,))
        db.execute("update retention set success=%s, failure=%s", (success, failure))
        db.execute("update runs set purged_at=now() where closed_at is not null")
        db.execute(
            """insert into runs(run_id,namespace,tenant,workflow,input,status,closed_at)
            select gen_random_uuid(),'cloud','probe','cloud.prepare_snapshot.v1',
                   '{}',status,closed_at from (values
              ('SUCCEEDED', now()-interval '16 days'),
              ('CANCELLED', now()-interval '20 days'),
              ('FAILED', now()-interval '31 days'),
              ('TIMED_OUT', now()-interval '9 days'),
              ('SUCCEEDED', now()-interval '8 days'),
              ('CANCELLED', now())
            ) sample(status,closed_at)""",
        )
        if success == "1 month":
            # Both dates expire on February 29, in reverse order by time.
            db.execute(
                """update runs set closed_at=case status
                     when 'SUCCEEDED' then '2024-01-30 20:00'::timestamptz
                     else '2024-01-31 01:00'::timestamptz end
                   where tenant='probe' and status in ('SUCCEEDED','CANCELLED')""",
            )
        assert one(
            db,
            """select (monitoring()->>'cleanup_lag_seconds')::numeric =
               greatest(0,extract(epoch from now()-min(closed_at+
                 case when status in ('FAILED','TIMED_OUT')
                 then failure else success end)))
               from runs cross join retention
               where purged_at is null and closed_at is not null""",
        )
        expected = db.execute(
            """select run_id from runs cross join retention
               where purged_at is null and closed_at<=now()-
               case when status in ('FAILED','TIMED_OUT') then failure else success end
               order by run_id""",
        ).fetchall()
        assert one(
            db,
            "select processed from cleanup_category(now(),200,'history')",
        ) == len(expected)
        assert (
            db.execute(
                "select run_id from runs where tenant='probe' "
                "and purged_at is not null order by run_id",
            ).fetchall()
            == expected
        )
        assert one(db, "select monitoring()->>'cleanup_lag_seconds'") == "0"


def test_qc01_qc02_upgrade_from_v18(db: psycopg.Connection) -> None:
    """Preserve old decisions, including JSON null, and close the legacy grant."""
    with _old_journal(db, 18) as (journal, dsn):
        journal.execute("""
            do $$begin
              if not exists(select from pg_roles where rolname='qc_worker') then
                create role qc_worker nologin;
              end if;
              if not exists(select from pg_roles where rolname='qc_upgrade_reader') then
                create role qc_upgrade_reader nologin;
              end if;
            end$$;
            grant execute on function subscription_worker(text,jsonb)
                to qc_worker, qc_upgrade_reader;
            insert into catalog(name,registration_id,definition)
            values ('legacy','r1','{"kind":"workflow","version":"1"}');
            with prior as (
               insert into runs(run_id,namespace,tenant,workflow,workflow_id,
                   input,status,closed_at,result,eligible_at)
               values (gen_random_uuid(),'cloud','test','legacy','vm',
                   '{}','SUCCEEDED',now(),'null',now()-interval '1 day')
               returning *
            )
            insert into request_keys(namespace,tenant,workflow,key,request,run_id)
              select namespace,tenant,workflow,'retained','{}',run_id from prior;
            update runs set workflow_id=(
                select string_agg(gen_random_uuid()::text,'')
                  from generate_series(1,200)
            );
        """)
        for _ in range(2):
            subprocess.run(
                ["queuecumber", "db", "migrate", "--schema-only"],
                env={**os.environ, "QUEUECUMBER_LISTEN_DSN": dsn},
                check=True,
                timeout=15,
            )
            assert journal.execute("""
                select key,submitted_at=eligible_at,result='null'::jsonb
                from runs join request_keys using(run_id)
            """).fetchall() == [("retained", True, True)]
            assert journal.execute("""
                select has_function_privilege(
                    'qc_worker','subscription_worker(text,jsonb)','execute'),
                    has_function_privilege(
                    'qc_worker','subscription_worker_v17(text,jsonb)','execute'),
                    has_function_privilege(
                    'qc_worker','subscription_policy_request(text[],jsonb)','execute'),
                    has_function_privilege(
                    'qc_upgrade_reader','subscription_worker_v17(text,jsonb)','execute')
            """).fetchone() == (True, False, False, False)
