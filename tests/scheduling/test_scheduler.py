# SPDX-FileCopyrightText: Queuecumber contributors

"""Exercise routing, rate limits and recurring starts in PostgreSQL."""

import os
import subprocess
import time
from collections import Counter
from datetime import UTC, datetime, timedelta
from typing import TYPE_CHECKING
from urllib.request import urlopen
from uuid import uuid4

import psycopg
import pytest
from psycopg.types.json import Jsonb
from sqlalchemy.ext.asyncio import create_async_engine

from examples.scheduler import Request, app, batch, make_disk, normal, reject
from queuecumber import Client, activate
from queuecumber.scheduling import schedule_definition
from tests.support.postgres import call, claim, connect, finish, race, session
from tests.support.queries import children, one, status
from tests.support.runtime import op

if TYPE_CHECKING:
    from collections.abc import Callable, Iterator


@pytest.fixture
def db() -> Iterator[psycopg.Connection]:
    """Open the test journal."""
    with connect() as db:
        db.execute(
            "truncate runs,request_keys,worker_sessions,turns,buckets,"
            "activations cascade",
        )
        db.execute("delete from schedules where owner='api'")
        db.execute("update deployments set build='001',generation=1")
        yield db


def submit(db: psycopg.Connection, h: str, x: object) -> str:
    """Submit a workflow to the test journal."""
    return call(
        db,
        "start",
        workflow=h,
        input=x,
        run=str(uuid4()),
        namespace="cloud",
        tenant="t",
        key=str(uuid4()),
    )


def test_ac401_routing(db: psycopg.Connection) -> None:
    r = submit(db, "gpu", "a")
    sid = session(db)
    assert not claim(db, sid)
    assert db.execute(
        "select queue,version,reason from waiting_commands where run_id=%s",
        (r,),
    ).fetchone() == ("gpu", "2", "SLEEPING_POOL")
    db.execute("update worker_sessions set queue='gpu',build='old'")
    assert one(db, "select reason from waiting_commands") == "UNAVAILABLE_BUILD"
    db.execute("update worker_sessions set build='001',manifest='{}'")
    assert not claim(db, sid)
    db.execute("update worker_sessions set manifest=null")
    assert not claim(db, sid, "async_io")
    assert claim(db, sid)["token"]["run_id"] == r
    print("gpu version 2 routed")


def test_ac401_poll_only_free_due_pools(db: psycopg.Connection) -> None:
    sid = str(uuid4())
    info = {
        "session": sid,
        "build": "001",
        "ready": True,
        "slots": {"workflow": 1},
    }
    pools = ["workflow", "async_io", "workflow", "isolated"]

    def poll() -> list[str]:
        return op(db, "scan", **info, free=pools)["pools"]

    plan = op(db, "scan", **info, register=True, free=[])
    assert plan["admit"]
    assert plan["pools"] == []
    assert poll() == []
    submit(db, "gpu", "other-queue")
    assert poll() == []
    run = submit(db, "normal", "local")
    assert poll() == ["workflow"]
    assert op(db, "scan", **info, free=["async_io"])["pools"] == []
    db.execute(
        "update commands set retry_at=now()+interval '800 ms' where run_id=%s",
        (run,),
    )
    plan = op(db, "scan", **info, free=pools)
    assert plan["pools"] == []
    assert 0 < plan["delay_ms"] <= 800
    # Commands outside an open execution window have no finite deadline.
    db.execute(
        "update commands set due_at='infinity',retry_at=null where run_id=%s",
        (run,),
    )
    plan = op(db, "scan", **info, free=pools)
    assert plan["pools"] == []
    assert plan["delay_ms"] == 1000
    db.execute("update commands set due_at=now() where run_id=%s", (run,))
    assert poll() == ["workflow"]
    job = claim(db, sid)
    assert job["token"]["run_id"] == run
    assert poll() == []
    finish(db, job, command={"kind": "sleep", "duration_ms": 0, "step_id": "s1"})
    # Worker scans never process global timers. The coordinator does that once.
    assert poll() == []
    call(db, "tick")
    assert poll() == ["workflow"]
    op(db, "drain", session=sid, generation=plan["generation"])
    assert poll() == []


def test_ac401_direct_wakeup(db: psycopg.Connection) -> None:
    ids = [str(uuid4()) for _ in range(4)]
    with connect() as observer:
        observer.execute("listen queuecumber_ready")
        for i, sid in enumerate(ids):
            op(
                db,
                "register",
                session=sid,
                build="001",
                ready=True,
                queue="gpu" if i == 2 else "default",
                slots={"workflow" if i < 3 else "async_io": 1},
            )
            observer.execute(
                psycopg.sql.SQL("listen {}").format(
                    psycopg.sql.Identifier("qc_" + sid.replace("-", "")),
                ),
            )

        with db.transaction(force_rollback=True):
            submit(db, "normal", "rollback")
        assert not list(observer.notifies(timeout=0.1, stop_after=1))
        submit(db, "normal", "direct")
        events = list(observer.notifies(timeout=0.2, stop_after=2))
        assert len(events) == 1
        eligible = {"qc_" + s.replace("-", "") for s in ids[:2]}
        assert events[0].channel in eligible

        # Even if the command IDs all fall in one UUID range, no single
        # supervisor owns that range. NOTIFY coalesces repeats per transaction.
        db.execute("select setseed(0.125)")
        db.execute("select wake_worker_for(c) from commands c, generate_series(1,64)")
        batch = list(observer.notifies(timeout=1, stop_after=2))
        assert {event.channel for event in batch} == eligible
        db.execute("update worker_sessions set expires_at=now() where id=%s", (ids[0],))
        submit(db, "normal", "after-expiry")
        assert next(observer.notifies(timeout=1)).channel == "qc_" + ids[1].replace(
            "-",
            "",
        )

        # Only one eligible workflow slot remains, and it is occupied.
        assert claim(db, ids[1])
        submit(db, "normal", "busy")
        assert not list(observer.notifies(timeout=0.1, stop_after=1))


def test_ac504_concurrent_history_writes_share_management_hint(
    db: psycopg.Connection,
) -> None:
    # Initialize the route in a separate transaction before testing hints.
    submit(db, "normal", "seed")
    with connect() as observer, connect() as peer:
        observer.execute("listen qc_changes")
        peer.execute("set statement_timeout=1000")
        with db.transaction():
            submit(db, "normal", "first")
            run = submit(peer, "normal", "second")
            assert status(peer, run) == "QUEUED"
            assert not list(observer.notifies(timeout=0.1, stop_after=1))
        assert len(list(observer.notifies(timeout=0.3, stop_after=1))) == 1

        # A rollback can lose a hint, never a peer's committed history.
        with db.transaction(force_rollback=True):
            submit(db, "normal", "rollback")
            committed = submit(peer, "normal", "committed")
        assert status(observer, committed) == "QUEUED"
        assert not list(observer.notifies(timeout=0.1, stop_after=1))
        submit(peer, "normal", "later")
        assert len(list(observer.notifies(timeout=0.3, stop_after=1))) == 1


def test_concurrent_enqueues_share_worker_wakeup_hint(
    db: psycopg.Connection,
) -> None:
    # Initialize the route in a separate transaction before testing hints.
    submit(db, "normal", "seed")
    sid = str(uuid4())
    op(
        db,
        "register",
        session=sid,
        node="solo",
        build="001",
        ready=True,
        queue="default",
        slots={"workflow": 1},
    )
    channel = "qc_" + sid.replace("-", "")
    with connect() as observer, connect() as peer:
        observer.execute(
            psycopg.sql.SQL("listen {}").format(psycopg.sql.Identifier(channel)),
        )
        peer.execute("set statement_timeout=1000")
        with db.transaction():
            first = submit(db, "normal", "first")
            second = submit(peer, "normal", "second")
            assert status(peer, second) == "QUEUED"
            assert not list(observer.notifies(timeout=0.1, stop_after=1))
        assert status(observer, first) == "QUEUED"
        events = list(observer.notifies(timeout=0.3, stop_after=2))
        assert len(events) == 1
        assert events[0].channel == channel


def test_ac401_pulse_writes_on_change_or_renewal(db: psycopg.Connection) -> None:
    sid = str(uuid4())
    info = {
        "session": sid,
        "node": "test",
        "build": "001",
        "ready": True,
        "slots": {"workflow": 1},
    }
    initial = op(db, "register", **info)
    stamp = "select xmin::text from worker_sessions where id=%s"
    before = one(db, stamp, sid)
    assert op(db, "pulse", **info) == initial
    assert one(db, stamp, sid) == before
    info["ready"] = False
    op(db, "pulse", **info)
    assert not one(db, "select ready from worker_sessions where id=%s", sid)
    db.execute("update worker_sessions set expires_at=now() where id=%s", (sid,))
    op(db, "pulse", **info)
    assert one(
        db,
        "select expires_at > now()+interval '15 seconds' "
        "from worker_sessions where id=%s",
        sid,
    )
    op(db, "drain", session=sid, generation=initial["generation"])
    assert not op(db, "pulse", **info)["admit"]


def test_ac402_wake_on_release_only(db: psycopg.Connection) -> None:
    sid = session(db)
    submit(db, "normal", "local")
    with connect() as observer:
        observer.execute("listen queuecumber_ready")
        finish(db, claim(db, sid), success="done")
        assert not list(observer.notifies(timeout=0.1, stop_after=1))

        disk = {"project": "p", "disk": "d"}
        submit(db, "reject", disk)
        submit(db, "wait", disk)
        assert not list(observer.notifies(timeout=0.1, stop_after=1))
        finish(db, claim(db, sid), success="done")
        wake = list(observer.notifies(timeout=1, stop_after=1))
        assert [event.payload for event in wake] == ["release"]


def test_ac402_lock(db: psycopg.Connection) -> None:
    x = {"project": "p", "disk": "d"}
    r = submit(db, "reject", x)
    with pytest.raises(psycopg.Error):
        submit(db, "reject", x)
    w = submit(db, "wait", x)
    sid = session(db)
    assert claim(db, sid)["token"]["run_id"] == r
    assert not claim(db, sid)
    assert one(db, "select reason from waiting_commands") == "LOCK"
    call(db, "cancel", run=r)
    assert claim(db, sid)["token"]["run_id"] == w


def test_ac402_delay_skips_locked_and_unavailable_work(db: psycopg.Connection) -> None:
    sid = session(db)
    x = {"project": "p", "disk": "d"}
    owner = submit(db, "reject", x)
    waiter = submit(db, "wait", x)
    assert claim(db, sid)["token"]["run_id"] == owner
    assert call(db, "delay", session=sid, free=["workflow"]) == 5000
    ready = submit(db, "normal", "project")
    assert call(db, "delay", session=sid, free=["async_io"]) == 5000
    assert call(db, "delay", session=sid, free=[]) == 5000
    assert call(db, "delay", session=sid, free=["workflow", "workflow"]) == 1
    db.execute(
        "update commands set retry_at=now()+interval '1 hour' where run_id=%s",
        (ready,),
    )
    assert call(db, "delay", session=sid, free=["workflow"]) == 5000
    call(db, "cancel", run=owner)
    assert call(db, "delay", session=sid, free=["workflow"]) == 1
    assert claim(db, sid)["token"]["run_id"] == waiter


async def test_ac402_quota(db: psycopg.Connection) -> None:
    sid = session(db)
    inputs = [{"project": "p", "disk": str(i)} for i in range(10)]
    parents = [submit(db, "batch", inputs) for _ in range(2)]
    for r in parents:
        j = claim(db, sid)
        finish(db, j, **await activate(batch, j["input"], j["history"], r))
    jobs = [claim(db, sid) for _ in range(9)]
    contenders = [session(db) for _ in range(3)]
    more = race(*(lambda conn, s=s: claim(conn, s) for s in contenders))
    jobs.extend(j for j in more if j)
    assert len(jobs) == 10
    for j in jobs[:3]:
        finish(
            db,
            j,
            command={"step_id": "s1", "handler": "make_disk", "input": j["input"]},
        )
        finish(db, claim(db, sid, "async_io"), unknown="lost")
        assert status(db, j["token"]["run_id"]) == "NEEDS_REVIEW"
    for r in parents:
        assert sum(status(db, z) != "QUEUED" for z in children(db, r)) <= 6
    submit(db, "vm", inputs[0])
    assert not claim(db, session(db))
    other = submit(db, "vm", {"project": "q", "disk": "one"})
    assert claim(db, sid)["token"]["run_id"] == other
    z = jobs[0]["token"]["run_id"]
    call(
        db,
        "resolve",
        run=z,
        namespace="cloud",
        tenant="t",
        step="s1",
        value="disk",
        reason="confirmed",
        revision=one(db, "select revision from runs where run_id=%s", z),
        decision=str(uuid4()),
    )
    assert claim(db, sid)["token"]["run_id"] == z
    assert one(db, "select count(*) from reservations where key='p'") == 10
    call(db, "cancel", run=z)
    assert one(db, "select count(*) from reservations where key='p'") == 9
    assert claim(db, sid)
    print("10 reserved including 3 reviews, independent project admitted")


def claim_batch(db: psycopg.Connection, sid: str, capacity: int) -> list[dict]:
    return call(db, "claim_batch", session=sid, pool="workflow", capacity=capacity)


def test_ac403_unkeyed_queue_skips_inflight_claims(db: psycopg.Connection) -> None:
    expected = [submit(db, "gpu", str(i)) for i in range(3)]
    first, second = session(db), session(db)
    db.execute("update worker_sessions set queue='gpu'")
    with connect() as peer, db.transaction(force_rollback=True):
        assert claim(db, first)["token"]["run_id"] == expected[0]
        job = claim(peer, second)
        assert job
        assert job["token"]["run_id"] == expected[1]
    # Rolling back the first claim makes only that command available again.
    jobs = claim_batch(db, first, 4)
    assert [j["token"]["run_id"] for j in jobs] == [expected[0], expected[2]]
    assert claim_batch(db, second, 2) == []


def test_ac403_batch_advances_each_weight_and_key(db: psycopg.Connection) -> None:
    first, second = session(db), session(db)
    for name in ("high", "normal", "low"):
        for i in range(12):
            submit(db, name, "a" if i < 10 else "b")
    with connect() as peer, db.transaction():
        jobs = claim_batch(db, first, 4)
        assert len(jobs) == 4
        assert claim_batch(peer, second, 4) == []
    jobs += claim_batch(db, second, 3) + claim_batch(db, first, 4)
    jobs += claim_batch(db, second, 1)
    assert [job["handler"] for job in jobs] == ["high"] * 8 + ["normal"] * 3 + ["low"]
    assert [job["input"] for job in jobs[8:11]] == ["a", "b", "a"]
    assert len({job["token"]["attempt_id"] for job in jobs}) == 12
    for job in jobs:
        assert finish(db, job, success="ok")["status"] == "COMMITTED"


def test_ac402_batch_bounds_and_quota(db: psycopg.Connection) -> None:
    sid = session(db)
    for i in range(12):
        submit(db, "vm", {"project": "p", "disk": str(i)})
    for capacity in (0, 5):
        with pytest.raises(psycopg.Error, match="claim capacity"):
            claim_batch(db, sid, capacity)
    assert one(db, "select count(*) from attempts") == 0
    assert [len(claim_batch(db, sid, 4)) for _ in range(4)] == [4, 4, 2, 0]
    assert one(db, "select count(*) from reservations where key='p'") == 10
    db.execute("update worker_sessions set mode='DRAINING'")
    submit(db, "high", "ready")
    assert not claim_batch(db, sid, 4)


def test_ac403_skip_ineligible_before_limiting_candidates(
    db: psycopg.Connection,
) -> None:
    sid = session(db)
    submit(db, "normal", "b")
    first = claim(db, sid)
    assert first["input"] == "b"
    finish(db, first, success="ok")
    for _ in range(40):
        submit(db, "normal", "c")
    db.execute("update runs set deadline_at=now() where closed_at is null")
    expected = [submit(db, "normal", value) for value in ("a", "d", "d")]
    # The cursor at b must skip all expired c runs, visit d, wrap to a,
    # then return to the second d. Keep FIFO within the same fairness key.
    for index in (1, 0, 2):
        job = claim(db, sid)
        assert job["token"]["run_id"] == expected[index]
        finish(db, job, success="ok")
    assert not claim(db, sid)


def test_ac403_weights(db: psycopg.Connection) -> None:
    for h, n in [("high", 900), ("normal", 1000), ("low", 150)]:
        db.execute(
            """
                select queuecumber.apply('start',jsonb_build_object('workflow',
                    %s::text,'input','p','run',gen_random_uuid(),'namespace',
                    'cloud','tenant','t','key',gen_random_uuid())) from
                    generate_series(1,%s)
                """,
            (h, n),
        )
    submit(db, "normal", "q")
    sid = session(db)
    counts = Counter()
    for i in range(1200):
        if i % 100 == 0:
            call(db, "pulse", session=sid)
        j = claim(db, sid)
        counts[j["handler"]] += 1
        if j["input"] == "q":
            small = i
        finish(db, j, success="ok")
    assert counts == {"high": 800, "normal": 300, "low": 100}
    assert small < 12
    print("serial", counts, "small", small + 1)

    def take(conn: psycopg.Connection) -> object:
        s = session(conn)
        result = []
        for i in range(60):
            if i == 30:
                s = session(conn)

            deadline = time.monotonic() + 3
            while not (j := claim(conn, s)):
                assert time.monotonic() < deadline
                time.sleep(0.001)
            result.append(j["handler"])
            finish(conn, j, success="ok")
        return result

    a, b = race(take, take)
    assert Counter(a + b) == {"high": 80, "normal": 30, "low": 10}
    db.execute(
        "update commands set due_at='infinity' where priority<>1 and state='READY'",
    )
    assert claim(db, sid)["handler"] == "normal"
    print("parallel", Counter(a + b))


def test_ac404_batch_skips_rate_key_held_by_another_claim(
    db: psycopg.Connection,
) -> None:
    first, second = session(db), session(db)
    for key in ("a", "a", "b"):
        submit(db, "limited", key)
        finish(
            db,
            claim(db, first),
            command={"step_id": "s1", "handler": "call", "input": key},
        )

    with connect() as peer, db.transaction(force_rollback=True):
        assert claim(db, first, "async_io")["input"] == "a"
        peer.execute("set statement_timeout=1000")
        jobs = call(peer, "claim_batch", session=second, pool="async_io", capacity=4)
        assert [j["input"] for j in jobs] == ["b"]

    jobs = call(db, "claim_batch", session=first, pool="async_io", capacity=4)
    assert [j["input"] for j in jobs] == ["a", "a"]
    assert one(db, "select count(*) from permits where charged") == 3


def test_ac404_permit(db: psycopg.Connection) -> None:
    sid = session(db)
    submit(db, "limited", "p")
    finish(
        db,
        claim(db, sid),
        command={"step_id": "s1", "handler": "call", "input": "p"},
    )
    j = claim(db, sid, "async_io")
    data = {
        "session": sid,
        "token": j["token"],
        "policy": "nova",
        "key": "p",
        "correlation": str(uuid4()),
    }
    for _ in range(2):
        assert call(db, "permit", **data) == 0
    assert one(db, "select count(*) from permits where charged") == 1
    with pytest.raises(psycopg.Error):
        call(db, "permit", **(data | {"key": "q"}))
    assert call(db, "permit", **(data | {"correlation": str(uuid4())})) == 0
    assert one(db, "select count(*) from permits where charged") == 2
    db.execute("update buckets set balance=0")
    db.execute("update attempts set attempt_deadline=clock_timestamp()+interval '1 ms'")
    assert call(db, "permit", **(data | {"correlation": str(uuid4())})) == -1


def _until_ready(fn: Callable) -> None:
    end = time.monotonic() + 25
    while time.monotonic() < end:
        if fn():
            return
        time.sleep(0.05)
    raise TimeoutError


def test_ac405_coordinator_failover(db: psycopg.Connection) -> None:
    def leader() -> int | None:
        row = db.execute(
            "select pid from pg_locks where locktype='advisory' and classid=0 "
            "and objid=17439002 and objsubid=1 and granted",
        ).fetchall()
        assert len(row) <= 1
        return row[0][0] if row else None

    def metrics(node: int) -> list[str]:
        with urlopen(f"http://127.0.0.1:{18700 + node}/metrics", timeout=2) as reply:
            return reply.read().decode().splitlines()

    workers = []
    try:
        workers.extend(
            subprocess.Popen(
                ["queuecumber", "worker", "start"],
                env=os.environ
                | {"QUEUECUMBER_HTTP": f"127.0.0.1:{18700 + i}", "NODE": str(i)},
                stdout=subprocess.DEVNULL,
            )
            for i in range(2)
        )
        _until_ready(
            lambda: one(db, "select count(*) from worker_sessions where ready") == 2,
        )
        _until_ready(leader)
        _until_ready(
            lambda: one(
                db,
                "select count(*) from worker_sessions where sampled_at is not null",
            ),
        )
        assert (
            one(db, "select count(*) from worker_sessions where sampled_at is not null")
            == 1
        )
        old = leader()
        first = int(
            one(db, "select node from worker_sessions where sampled_at is not null"),
        )
        for i in range(2):
            _until_ready(lambda i=i: "queuecumber_queue_depth 0" in metrics(i))
            assert f"queuecumber_coordinator {int(i == first)}" in metrics(i)
        workers[first].terminate()
        workers[first].wait(timeout=10)
        _until_ready(lambda: leader() not in (None, old))
        _until_ready(
            lambda: one(
                db,
                "select sampled_at is not null from worker_sessions where node=%s",
                str(1 - first),
            ),
        )

        assert "queuecumber_coordinator 1" in metrics(1 - first)
        # Force the remaining supervisor to lose its PostgreSQL session with
        # a pending timer on a queue neither worker serves.
        sid = session(db)
        db.execute("update worker_sessions set queue='gpu' where id=%s", (sid,))
        timed = submit(db, "gpu", "timer")
        old = leader()
        with db.transaction():
            finish(
                db,
                claim(db, sid),
                command={"kind": "sleep", "duration_ms": 10, "step_id": "s1"},
            )
            assert one(db, "select pg_terminate_backend(%s,2000)", old)
        _until_ready(lambda: leader() not in (None, old))
        _until_ready(
            lambda: one(db, "select state='FIRED' from timers where run_id=%s", timed),
        )
        assert (
            one(
                db,
                "select count(*) from history where run_id=%s "
                "and data->>'event'='TimerFired'",
                timed,
            )
            == 1
        )
        run = submit(db, "normal", "after-loss")
        _until_ready(lambda: status(db, run) == "SUCCEEDED")
        assert one(db, "select count(*) from attempts where run_id=%s", run) == 1
    finally:
        for w in workers:
            w.terminate()
        for w in workers:
            w.wait(timeout=10)


def test_ac404_workers(db: psycopg.Connection) -> None:
    workers = []
    try:
        workers.extend(
            subprocess.Popen(
                ["queuecumber", "worker", "start"],
                env={
                    **os.environ,
                    "QUEUECUMBER_HTTP": "127.0.0.1:0",
                    "NODE": str(i),
                },
                stdout=subprocess.DEVNULL,
            )
            for i in range(3)
        )

        _until_ready(
            lambda: one(db, "select count(*) from worker_sessions where ready") == 3,
        )
        for _ in range(12):
            submit(db, "limited", "shared")
        _until_ready(
            lambda: one(db, "select count(*) from runs where status='SUCCEEDED'") == 12,
        )
        assert (
            one(db, "select count(distinct session_id) from attempts where step_id<>''")
            == 3
        )
        assert one(db, "select count(*) from permits where not charged") == 24
        times = [
            r[0]
            for r in db.execute(
                "select granted_at from permits where charged order by granted_at",
            )
        ]
        assert len(times) == 36
        for i, t in enumerate(times):
            for j, u in enumerate(times[i:]):
                assert j + 1 <= 3 + 10 * ((u - t).total_seconds() + 0.005)
        print(
            "3 workers",
            len(times),
            "charges in",
            (times[-1] - times[0]).total_seconds(),
            "seconds",
        )
    finally:
        for w in workers:
            w.terminate()
        for w in workers:
            try:
                w.wait(6)
            except subprocess.TimeoutExpired:
                w.kill()
                w.wait()


def test_ac404_renew_and_cancel_during_permit_wait(db: psycopg.Connection) -> None:
    worker = subprocess.Popen(
        ["queuecumber", "worker", "start"],
        env={**os.environ, "QUEUECUMBER_HTTP": "127.0.0.1:0"},
        stdout=subprocess.DEVNULL,
    )
    try:
        _until_ready(
            lambda: one(db, "select count(*) from worker_sessions where ready"),
        )
        assert one(db, "select spend('cloud','export','first')") == 0
        first = submit(db, "export", "first")
        _until_ready(
            lambda: one(db, "select count(*) from permit_requests where key='first'"),
        )
        lease = one(db, "select lease_until from attempts where step_id='s1'")
        _until_ready(
            lambda: one(
                db,
                "select lease_until > %s from attempts where step_id='s1'",
                lease,
            ),
        )
        assert one(db, "select count(*) from permits") == 0
        db.execute("update buckets set balance=1 where key='first'")
        _until_ready(lambda: status(db, first) == "SUCCEEDED")
        assert one(db, "select count(*) from attempts where step_id='s1'") == 1
        assert one(db, "select count(*) from permit_requests") == 1
        assert one(db, "select count(*) from permits where charged") == 1

        assert one(db, "select spend('cloud','export','second')") == 0
        second = submit(db, "export", "second")
        _until_ready(
            lambda: one(db, "select count(*) from permit_requests where key='second'"),
        )
        started = time.monotonic()
        call(db, "cancel", run=second)
        _until_ready(lambda: status(db, second) == "CANCELLED")
        assert time.monotonic() - started < 5
        assert one(db, "select count(*) from permits where key='second'") == 0
    finally:
        worker.terminate()
        try:
            worker.wait(6)
        except subprocess.TimeoutExpired:
            worker.kill()
            worker.wait()


def test_ac405_dst(db: psycopg.Connection) -> None:
    def cron(expr: str, base: str) -> str:
        return str(
            one(
                db,
                "select cron_time(jsonb_build_object('zone','America/New_York',"
                "'fields',cron_spec(%s)),%s,1)",
                expr,
                base,
            ),
        )

    assert cron("30 2 * * *", "2026-03-08 00:00Z").startswith("2026-03-09 06:30")
    assert cron("30 1 * * *", "2026-11-01 00:00Z").startswith("2026-11-01 05:30")
    assert cron("30 1 * * *", "2026-11-01 05:31Z").startswith("2026-11-01 06:30")
    with pytest.raises(psycopg.Error):
        cron("62 * * * *", "2026-01-01 00:00Z")
    with pytest.raises(psycopg.Error):
        one(db, "select cron_spec('bad')")


def schedule(db: psycopg.Connection, name: str, **opts: object) -> str:
    """Install a test schedule."""
    config = {"interval": 300, "start": datetime.fromisoformat("2026-01-01T10:05:00Z")}
    d = schedule_definition(name, normal, "s", tenant="t", **(config | opts))
    return call(db, "schedule", name=name, namespace="cloud", tenant="t", definition=d)


def tick_at(db: psycopg.Connection, when: str) -> None:
    """Run the scheduler at a controlled instant."""
    db.execute("select schedule_tick(%s)", ("2026-01-01 " + when + "Z",))


def test_ac405_owner(db: psycopg.Connection) -> None:
    old = app.schedules["hourly"]
    call(
        db,
        "pause_schedule",
        namespace="cloud",
        tenant="t",
        name="hourly",
        paused=True,
    )
    schedule(db, "manual")
    with pytest.raises(psycopg.Error):
        schedule(db, "hourly")
    updated = old | {"interval_ms": 7200000}
    db.execute("select publish_schedule(%s,'B')", (Jsonb(updated),))
    sid = str(uuid4())
    op(
        db,
        "register",
        session=sid,
        build="B",
        node="b",
        slots={"workflow": 1, "async_io": 1, "isolated": 1},
        ready=True,
    )

    op(
        db,
        "register",
        session=str(uuid4()),
        build="B",
        queue="gpu",
        slots={"workflow": 1},
        ready=True,
    )

    def activate_b(c: psycopg.Connection) -> object:
        return op(c, "activate", group="cloud", build="B", generation=1, key="b")

    def publish_a(c: psycopg.Connection) -> None:
        c.execute("select publish_schedule(%s,'001')", (Jsonb(old),))

    race(activate_b, publish_a)
    publish_a(db)
    assert db.execute(
        "select build,paused,definition->>'interval_ms' from schedules where "
        "name='hourly'",
    ).fetchone() == ("B", True, "7200000")
    assert one(db, "select owner from schedules where name='manual'") == "api"
    race(lambda c: tick_at(c, "10:17"), lambda c: tick_at(c, "10:17"))
    assert one(db, "select count(*) from schedule_slots") == 1


def test_ac406_latest(db: psycopg.Connection) -> None:
    schedule(db, "latest", start=datetime.fromisoformat("2026-01-01T10:00:00Z"))
    tick_at(db, "10:00")
    r = one(db, "select run_id::text from schedule_slots")
    tick_at(db, "10:17")
    assert one(db, "select pending::time='10:15' from schedules where name='latest'")
    tick_at(db, "10:20")
    assert one(db, "select pending::time='10:20' from schedules where name='latest'")
    race(lambda c: call(c, "cancel", run=r), lambda c: tick_at(c, "10:22"))
    for _ in range(2):
        tick_at(db, "10:22")
    assert one(db, "select count(*) from schedule_slots") == 2
    assert (
        one(
            db,
            "select count(*) from schedule_slots join runs using(run_id) where "
            "scheduled_at_utc::time='10:20' and eligible_at::time='10:22'",
        )
        == 1
    )
    print("latest 10:20 eligible 10:22")


def test_ac406_policies(db: psycopg.Connection) -> None:
    schedule(db, "skip", misfire="SKIP")
    schedule(db, "merge")
    schedule(db, "catch", misfire="CATCH_UP", catch_up=2, overlap="PARALLEL")
    schedule(
        db,
        "once",
        interval=None,
        start=None,
        at=datetime.fromisoformat("2026-01-01T10:01:00Z"),
    )
    schedule(db, "busy", overlap="SKIP")
    schedule(db, "cron", interval=None, cron="*/5 * * * *")
    tick_at(db, "10:17")
    assert dict(
        db.execute("select name,count(*) from schedule_slots group by name").fetchall(),
    ) == {"merge": 1, "catch": 2, "once": 1, "busy": 1, "cron": 1}
    assert one(db, "select merged from schedules where name='merge'") == 2
    assert one(
        db,
        "select min(scheduled_at_utc)::time='10:10' from schedule_slots where "
        "name='catch'",
    )
    tick_at(db, "10:20")
    assert one(db, "select skipped from schedules where name='busy'") == 1
    assert one(db, "select count(*) from schedule_slots where name='skip'") == 1


def test_ac402_switch(db: psycopg.Connection) -> None:
    x = {"project": "p", "disk": "review"}
    old = session(db)
    for _ in range(11):
        submit(db, "vm", x)
    jobs = [claim(db, old) for _ in range(10)]
    for j in jobs[:3]:
        finish(db, j, command={"step_id": "s1", "handler": "make_disk", "input": x})
        finish(db, claim(db, old, "async_io"), unknown="lost")
    new = str(uuid4())
    op(
        db,
        "register",
        session=new,
        build="next",
        node="B",
        slots={"workflow": 1, "async_io": 1, "isolated": 1},
        ready=True,
    )
    req = {"group": "cloud", "build": "next", "generation": 1, "key": "switch"}
    with pytest.raises(psycopg.Error):
        op(db, "activate", **req)
    op(
        db,
        "register",
        session=str(uuid4()),
        build="next",
        queue="gpu",
        slots={"workflow": 1},
        ready=True,
    )
    assert op(db, "activate", **req) == 2
    assert not claim(db, old)
    assert not claim(db, new)
    finish(db, jobs[-1], success="ok")
    assert claim(db, new)["handler"] == "vm"
    assert one(db, "select count(*) from reservations") == 10
    assert (
        one(
            db,
            "select count(*) from reservations join runs using(run_id) where "
            "status='NEEDS_REVIEW'",
        )
        == 3
    )


def test_ac404_wait_replay(db: psycopg.Connection) -> None:
    sid = session(db)
    submit(db, "limited", "p")
    finish(
        db,
        claim(db, sid),
        command={"step_id": "s1", "handler": "call", "input": "p"},
    )
    j = claim(db, sid, "async_io")
    data = {
        "session": sid,
        "token": j["token"],
        "policy": "nova",
        "key": "other",
        "correlation": str(uuid4()),
    }
    db.execute("insert into buckets values('cloud','nova','other',0,clock_timestamp())")
    assert call(db, "permit", **data) > 0
    with pytest.raises(psycopg.Error):
        call(db, "permit", **(data | {"key": "changed"}))


async def test_ac405_client(db: psycopg.Connection) -> None:
    engine = create_async_engine(
        os.environ["QUEUECUMBER_LISTEN_DSN"].replace(
            "postgresql://",
            "postgresql+psycopg://",
        ),
    )
    try:
        c = Client(app, "cloud", "t", engine)
        assert await c.schedule(
            "night",
            normal,
            "tick",
            interval=300,
            start=datetime.now(UTC) - timedelta(days=1),
        )
        assert await c.pause_schedule("night")
        call(db, "tick")
        assert not one(db, "select count(*) from schedule_slots where name='night'")
        assert await c.pause_schedule("night", paused=False)
        assert one(db, "select next_at>now() from schedules where name='night'")
    finally:
        await engine.dispose()


def test_ac402_compensation(db: psycopg.Connection) -> None:
    sid = session(db)
    x = {"project": "disk", "disk": "unknown"}
    r = submit(db, "vm", x)

    defer = {
        "kind": "defer_compensation",
        "step_id": "s1",
        "handler": make_disk.name,
        "registration": make_disk.registration,
        "input": x,
        "on_failure": "STOP",
    }
    finish(db, claim(db, sid), deferred=[defer], failure="initial")
    j = claim(db, sid, "async_io")
    finish(db, j, unknown="disconnect")
    assert status(db, r) == "NEEDS_REVIEW"
    assert one(db, "select count(*) from reservations where run_id=%s", r) == 1
    call(
        db,
        "resolve",
        run=r,
        namespace="cloud",
        tenant="t",
        step="s1",
        value="deleted",
        reason="verified",
        revision=one(db, "select revision from runs where run_id=%s", r),
        decision=str(uuid4()),
    )
    assert status(db, r) == "FAILED"
    assert not one(db, "select count(*) from reservations where run_id=%s", r)


def test_ac404_retry(db: psycopg.Connection) -> None:
    sid = session(db)
    r = submit(db, "limited", "budget")
    finish(
        db,
        claim(db, sid),
        command={"step_id": "s1", "handler": "call", "input": "budget"},
    )
    j = claim(db, sid, "async_io")
    finish(db, j, failure="temporary", retryable=True)
    db.execute(
        "update commands set due_at=now() where run_id=%s and state='READY'",
        (r,),
    )
    db.execute("update buckets set balance=0,updated=now()+interval '1 second'")
    assert not claim(db, sid, "async_io")
    assert one(db, "select count(*) from attempts where step_id='s1'") == 1
    assert one(db, "select reason from waiting_commands") == "RATE"
    db.execute("update buckets set updated=now()-interval '1 second'")
    db.execute("update commands set retry_at=now() where run_id=%s", (r,))
    next_job = claim(db, sid, "async_io")
    assert next_job["number"] == 2
    assert one(db, "select count(*) from permits where charged") == 2


def test_ac402_reject_isolated(db: psycopg.Connection) -> None:
    x = {"project": "p", "disk": "busy"}
    submit(db, "reject", x)
    sid = session(db)
    claim(db, sid)
    parent = submit(db, "batch", [x])
    branch = {
        "step_id": "s1/b0",
        "handler": "reject",
        "registration": reject.registration,
        "input": x,
    }
    finish(
        db,
        claim(db, sid),
        command={
            "kind": "gather",
            "step_id": "s1",
            "concurrency": 1,
            "branches": [branch],
        },
    )
    call(db, "tick")
    assert status(db, children(db, parent)[0]) == "FAILED"


def test_ac406_reject_isolated(db: psycopg.Connection) -> None:
    submit(db, "reject", {"project": "p", "disk": "busy"})
    d = schedule_definition(
        "blocked",
        reject,
        Request("p", "busy"),
        tenant="t",
        at=datetime.fromisoformat("2026-01-01T10:05Z"),
    )
    call(db, "schedule", name="blocked", namespace="cloud", tenant="t", definition=d)
    schedule(db, "other")
    tick_at(db, "10:05")
    assert one(db, "select count(*) from schedule_slots where name='other'") == 1
    assert one(db, "select skipped from schedules where name='blocked'") == 1
