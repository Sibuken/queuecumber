# SPDX-FileCopyrightText: Queuecumber contributors

"""Exercise child workflows, signals, cancellation and compensation."""

import asyncio
import os
import subprocess
import sys
from contextlib import contextmanager
from typing import TYPE_CHECKING
from uuid import uuid4

import pytest
from sqlalchemy.exc import DBAPIError
from sqlalchemy.ext.asyncio import create_async_engine

from examples.vm_batch import (
    Approval,
    app,
    approval,
    batch,
    compensated_parent,
    delete,
    numeric_compensation,
    saga,
    spawn,
    sync,
    vm,
)
from queuecumber import (
    ActiveRunNotFound,
    AmbiguousActiveRun,
    Client,
    RunChanged,
    RunNotSignalable,
    SignalConflict,
    WorkflowFailed,
    activate,
)
from tests.support.postgres import call, claim, connect, finish, session
from tests.support.queries import children, events, one, status

if TYPE_CHECKING:
    from collections.abc import AsyncIterator, Callable, Iterator

    import psycopg


@pytest.fixture
async def lab() -> AsyncIterator[tuple[psycopg.Connection, Client]]:
    """Run a command in the isolated test environment."""
    engine = create_async_engine(
        os.environ["QUEUECUMBER_LISTEN_DSN"].replace(
            "postgresql://",
            "postgresql+psycopg://",
        ),
    )
    try:
        with connect() as db:
            yield db, Client(app, "cloud", "tenant", engine)
    finally:
        await engine.dispose()


@contextmanager
def worker() -> Iterator:
    """Run a worker for the scope of the test."""
    p = subprocess.Popen(["queuecumber", "worker", "start"], stdout=subprocess.DEVNULL)
    try:
        yield p
    finally:
        p.terminate()
        try:
            p.wait(6)
        except subprocess.TimeoutExpired:
            p.kill()
            p.wait()


async def until(check: Callable) -> None:
    """Poll until the condition holds or the deadline expires."""
    async with asyncio.timeout(18):
        # The condition is stored in PostgreSQL by a separate worker.
        while not check():  # noqa: ASYNC110
            await asyncio.sleep(0.03)


async def test_ac302_reverse(lab: tuple[psycopg.Connection, Client]) -> None:
    db, c = lab
    h = await c.start(batch, ["a", "a", "bad"])
    r = h.run_id
    sid = session(db)
    j = claim(db, sid)
    out = await activate(batch, j["input"], j["history"], r)
    assert finish(db, j, **out)["status"] == "COMMITTED"
    ids = children(db, r)
    assert len(set(ids)) == 3
    sid = session(db)
    assert finish(db, j, **out)["status"] == "DUPLICATE"
    jobs = [claim(db, sid) for _ in ids]
    for i in [2, 1, 0]:
        assert jobs[i]["token"]["run_id"] == ids[i]
        result = {"failure": "ValueError"} if i == 2 else {"success": str(i)}
        assert finish(db, jobs[i], **result)["status"] == "COMMITTED"
        call(db, "tick")
        assert finish(db, jobs[i], **result)["status"] == "DUPLICATE"
        if i:
            assert not claim(db, sid)
    j = claim(db, sid)
    out = await activate(batch, j["input"], j["history"], r)
    assert out == {"success": ["0", "1", "failed"]}
    finish(db, j, **out)
    assert await c.summary(r) == {"SUCCEEDED": 2, "FAILED": 1}
    print("reverse", await h.result(1))


async def spawn_with_compensation(
    db: psycopg.Connection,
    sid: str,
    run: str,
) -> tuple[dict, dict, dict]:
    """Claim two children and their parent's continuation in a controlled order."""
    parent = claim(db, sid)
    jobs = []
    for _ in range(2):
        out = await activate(
            compensated_parent,
            parent["input"],
            parent["history"],
            run,
        )
        assert finish(db, parent, **out)["status"] == "COMMITTED"
        child, parent = claim(db, sid), claim(db, sid)
        if child["token"]["run_id"] == run:
            child, parent = parent, child
        assert parent["token"]["run_id"] == run
        jobs.append(child)
    return parent, jobs[0], jobs[1]


@pytest.mark.parametrize(
    ("order", "expected", "terminal"),
    [
        ("children_first", "SUCCEEDED", "WorkflowSucceeded"),
        ("parent_first", "SUCCEEDED", "WorkflowSucceeded"),
        ("cancel", "CANCELLED", "Cancelled"),
        ("timeout", "TIMED_OUT", "TimedOut"),
    ],
)
async def test_parent_completion(
    lab: tuple[psycopg.Connection, Client],
    order: str,
    expected: str,
    terminal: str,
) -> None:
    db, c = lab
    r = (await c.start(compensated_parent, order)).run_id
    sid = session(db)
    parent, first, last = await spawn_with_compensation(db, sid, r)
    waiter = (await c.start(compensated_parent, order)).run_id
    if order == "cancel":
        assert await c.cancel(r)
    elif order == "timeout":
        db.execute("update runs set deadline_at=now() where run_id=%s", (r,))
        call(db, "tick")
    elif order == "parent_first":
        assert finish(db, parent, success="done")["status"] == "COMMITTED"
    finish(db, first, failure="ValueError")
    call(db, "tick")
    assert not claim(db, sid)
    assert one(db, "select count(*) from reservations where run_id=%s", r) == 1
    finish(db, last, success="ok")
    call(db, "tick")
    if order == "children_first":
        # Child delivery advanced the history since the parent was claimed.
        assert finish(db, parent, success="done")["status"] == "REVISION_CONFLICT"
        parent = claim(db, sid)
        assert parent["token"]["run_id"] == r
        assert finish(db, parent, success="done")["status"] == "COMMITTED"
    assert finish(db, last, success="ok")["status"] == "DUPLICATE"
    call(db, "tick")
    assert status(db, r) == expected
    assert [e["event"] for e in events(db, r)].count(terminal) == 1
    assert one(db, "select state from compensations where run_id=%s", r) == "DISMISSED"
    assert not one(db, "select count(*) from reservations where run_id=%s", r)
    job = claim(db, sid)
    assert job["token"]["run_id"] == waiter
    assert await c.cancel(waiter)
    assert not claim(db, sid)


@pytest.mark.parametrize("state", ["active", "stopped"])
async def test_parent_completion_during_compensation(
    lab: tuple[psycopg.Connection, Client],
    state: str,
) -> None:
    db, c = lab
    r = (await c.start(compensated_parent, "rollback")).run_id
    sid = session(db)
    parent, first, last = await spawn_with_compensation(db, sid, r)
    finish(db, parent, failure="ValueError")
    finish(db, first, success="ok")
    call(db, "tick")
    if state == "stopped":
        finish(db, claim(db, sid, "async_io"), failure="release failed")
    finish(db, last, success="ok")
    call(db, "tick")
    if state == "stopped":
        assert status(db, r) == "NEEDS_REVIEW"
        await c.resume(
            r,
            step="s1",
            decision=str(uuid4()),
            revision=len(events(db, r)),
        )
    assert status(db, r) == "WAITING"
    finish(db, claim(db, sid, "async_io"), success="released")
    assert status(db, r) == "FAILED"


@pytest.mark.parametrize(
    ("expected", "terminal"),
    [("CANCELLED", "Cancelled"), ("TIMED_OUT", "TimedOut")],
)
@pytest.mark.parametrize("outcome", ["stop_before", "stop_after", "success_after"])
async def test_parent_completion_with_pending_intent(
    lab: tuple[psycopg.Connection, Client],
    expected: str,
    terminal: str,
    outcome: str,
) -> None:
    db, c = lab
    r = (await c.start(compensated_parent, "rollback")).run_id
    sid = session(db)
    parent, first, last = await spawn_with_compensation(db, sid, r)
    finish(db, parent, failure="ValueError")
    finish(db, first, success="ok")
    call(db, "tick")
    release = claim(db, sid, "async_io")
    assert release["token"]["step_id"] == "s1"
    if outcome == "stop_before":
        finish(db, release, failure="release failed")
    if expected == "CANCELLED":
        assert await c.cancel(r)
    else:
        db.execute("update runs set deadline_at=now() where run_id=%s", (r,))
        call(db, "tick")
    if outcome == "stop_after":
        finish(db, release, failure="release failed")
    elif outcome == "success_after":
        finish(db, release, success="released")
    assert one(db, "select count(*) from reservations where run_id=%s", r) == 1
    assert finish(db, last, success="ok")["status"] == "COMMITTED"
    call(db, "tick")
    if outcome != "success_after":
        assert status(db, r) == "NEEDS_REVIEW"
        assert one(db, "select count(*) from reservations where run_id=%s", r) == 1
        assert not claim(db, sid, "async_io")
        await c.resume(
            r,
            step="s1",
            decision=str(uuid4()),
            revision=len(events(db, r)),
        )
        retry = claim(db, sid, "async_io")
        assert retry["token"]["step_id"] == "s1"
        assert retry["effect"] == release["effect"]
        assert one(db, "select count(*) from reservations where run_id=%s", r) == 1
        assert finish(db, retry, success="released")["status"] == "COMMITTED"
    assert finish(db, last, success="ok")["status"] == "DUPLICATE"
    call(db, "tick")
    assert status(db, r) == expected
    history = [e["event"] for e in events(db, r)]
    assert history.count("ActivitySucceeded") == 1
    assert [
        e
        for e in history
        if e in {"WorkflowFailed", "WorkflowSucceeded", "Cancelled", "TimedOut"}
    ] == [terminal]
    assert one(db, "select state from compensations where run_id=%s", r) == "DONE"
    assert not one(db, "select count(*) from reservations where run_id=%s", r)
    assert not claim(db, sid, "async_io")


async def test_parent_completion_unknown_after_resume(
    lab: tuple[psycopg.Connection, Client],
) -> None:
    db, c = lab
    r = (await c.start(compensated_parent, "rollback")).run_id
    sid = session(db)
    parent, first, last = await spawn_with_compensation(db, sid, r)
    finish(db, parent, failure="ValueError")
    finish(db, first, success="ok")
    call(db, "tick")
    finish(db, claim(db, sid, "async_io"), failure="release failed")
    seq = await c.signal(r, Approval("yes"), signal_id="old")
    assert await c.cancel(r)
    assert await c.resume(
        r,
        step="s1",
        decision=str(uuid4()),
        revision=len(events(db, r)),
    )
    assert await c.signal(r, Approval("yes"), signal_id="old") == seq
    with pytest.raises(DBAPIError, match="invalid signal"):
        await c.signal(r, Approval("yes"), signal_id="new")
    finish(db, claim(db, sid, "async_io"), unknown="lost")
    finish(db, last, success="ok")
    call(db, "tick")
    assert status(db, r) == "NEEDS_REVIEW"
    assert one(db, "select count(*) from reservations where run_id=%s", r) == 1
    call(
        db,
        "resolve",
        run=r,
        namespace="cloud",
        tenant="tenant",
        step="s1",
        decision=str(uuid4()),
        revision=len(events(db, r)),
        value="released",
    )
    assert status(db, r) == "CANCELLED"
    assert not one(db, "select count(*) from reservations where run_id=%s", r)


async def test_ac302_collect_and_wait(lab: tuple[psycopg.Connection, Client]) -> None:
    db, c = lab
    h = await c.start(batch, ["ok", "rollback", "review"])
    with worker():
        await until(
            lambda: (
                children(db, h.run_id)
                and status(db, children(db, h.run_id)[2]) == "NEEDS_REVIEW"
            ),
        )
        a, b, d = children(db, h.run_id)
        await until(lambda: status(db, b) == "FAILED")
        assert status(db, a) == "SUCCEEDED"
        assert status(db, h.run_id) == "WAITING"
        assert one(db, "select state from compensations where run_id=%s", b) == "DONE"
        assert not one(
            db,
            "select count(*) from attempts where run_id=%s and state='RUNNING'",
            h.run_id,
        )
    with worker():
        call(
            db,
            "resolve",
            run=d,
            namespace="cloud",
            tenant="tenant",
            revision=len(events(db, d)),
            step="s1",
            decision=str(uuid4()),
            value="verified",
        )
        assert await h.result(15) == ["ok", "failed", "verified"]
        assert await (await c.start(spawn, "simple")).result(8) == "simple"
        wait = await c.start(spawn, "wait")
        await until(
            lambda: one(
                db,
                "select closing is not null from runs where run_id=%s",
                wait.run_id,
            ),
        )
        assert await wait.status() == "WAITING"
        await c.signal(children(db, wait.run_id)[0], Approval("yes"), signal_id="early")
        assert await wait.result(10) == "done"
        print("collect", await c.summary(h.run_id))


@pytest.mark.parametrize("order", ["early", "signal", "timer"])
async def test_ac303(lab: tuple[psycopg.Connection, Client], order: str) -> None:
    db, c = lab
    h = await c.start(approval, "a")
    r = h.run_id

    async def signal() -> int:
        return await c.signal(r, Approval("yes"), signal_id="id")

    with pytest.raises(DBAPIError):
        await c.signal(r, 1, signal_id="wrong")
    if order == "early":
        assert await signal() == await signal()
    with worker():
        if order != "early":
            await until(
                lambda: one(db, "select count(*) from timers where run_id=%s", r),
            )
            with db.transaction():
                db.execute("select 1 from runs where run_id=%s for update", (r,))
                db.execute("update timers set due_at=now() where run_id=%s", (r,))
                request = {
                    "run": r,
                    "namespace": "cloud",
                    "tenant": "tenant",
                    "schema": approval.definition["signals"][0],
                    "value": {"project": "yes"},
                    "id": "id",
                }
                if order == "timer":
                    call(db, "tick")
                call(db, "signal", **request)
                call(db, "tick")
        assert await h.result(12) == ("expired" if order == "timer" else "yes")
        assert await signal() == await signal()
        with pytest.raises(DBAPIError):
            await c.signal(r, Approval("no"), signal_id="id")
        assert one(db, "select count(consumed) from signals where run_id=%s", r) == int(
            order != "timer",
        )
        assert one(db, "select count(*) from timers where run_id=%s", r) == int(
            order != "early",
        )


@pytest.mark.parametrize("case", ["negative_zero", "exponent"])
async def test_compensation_replay_after_timer(
    lab: tuple[psycopg.Connection, Client],
    case: str,
) -> None:
    db, c = lab
    h = await c.start(numeric_compensation, case)
    with worker():
        assert await h.result(10) == "ok"
    assert any(e["event"] == "TimerFired" for e in events(db, h.run_id))


async def test_ac304(lab: tuple[psycopg.Connection, Client]) -> None:
    db, c = lab
    h = await c.start(saga, "stop")
    r = h.run_id
    with worker():
        await until(lambda: status(db, r) == "NEEDS_REVIEW")
    assert (
        one(db, "select closing->>'failure' from runs where run_id=%s", r)
        == "ActivityError"
    )
    assert one(db, "select calls from steps where run_id=%s and step_id='s1'", r) == 0
    retry = next(e for e in events(db, r) if e["event"] == "RetryScheduled")
    assert 0 <= retry["delay_ms"] <= 10
    assert retry["due_at"]
    with pytest.raises(DBAPIError):
        await c.rerun(r, idempotency_key="unsafe")
    await c.resume(
        r,
        step="s2",
        decision=str(uuid4()),
        revision=len(events(db, r)),
    )
    job = claim(db, session(db), "async_io")
    assert job["effect"] == r + "/s2"
    assert job["number"] == 3
    assert finish(db, job, success="deleted")["status"] == "COMMITTED"
    assert finish(db, job, success="deleted")["status"] == "DUPLICATE"
    with worker():
        with pytest.raises(WorkflowFailed):
            await h.result(10)
        assert [
            e["step_id"] for e in events(db, r) if e["event"] == "ActivitySucceeded"
        ] == ["s2", "s1"]
        explicit = await c.start(saga, "explicit")
        assert await explicit.result(12) == "explicit"
        assert [
            e["step_id"]
            for e in events(db, explicit.run_id)
            if e["event"] == "ActivitySucceeded"
        ] == ["s2", "s1"]
        cont = await c.start(saga, "continue")
        with pytest.raises(WorkflowFailed):
            await cont.result(10)
        assert (
            one(
                db,
                "select state from compensations where run_id=%s and step_id='s1'",
                cont.run_id,
            )
            == "DONE"
        )
        with pytest.raises(DBAPIError):
            await c.rerun(cont.run_id, idempotency_key="unsafe")


async def test_ac305(lab: tuple[psycopg.Connection, Client]) -> None:
    db, c = lab
    h = await c.start(batch, ["ok"] * 30 + ["wait"] * 10 + ["later"] * 60)
    r = h.run_id
    with worker():
        await until(
            lambda: (
                one(
                    db,
                    "select count(*) from children c join runs y on "
                    "y.run_id=c.child where parent=%s and y.status='WAITING'",
                    r,
                )
                == 10
            ),
        )
        ids = children(db, r)
        assert await c.summary(r) == {"SUCCEEDED": 30, "WAITING": 10, "QUEUED": 60}
        assert await c.cancel(r)
        assert await c.cancel(r)
        assert status(db, r) == "CANCELLING"
        for z in ids[30:40]:
            await c.signal(z, Approval("ok"), signal_id="1")
        await until(lambda: status(db, r) == "CANCELLED")
        assert await c.summary(r) == {"SUCCEEDED": 40, "CANCELLED": 60}
        assert not one(
            db,
            "select count(*) from attempts where run_id=any(%s::uuid[])",
            ids[40:],
        )
        assert len([e for e in events(db, r) if e["event"] == "Cancelled"]) == 1
        print("cancel", await c.summary(r))


async def test_ac306(lab: tuple[psycopg.Connection, Client]) -> None:
    db, c = lab
    h = await c.start(sync, "a")
    sid = session(db)
    db.execute("update runs set queue_deadline=now() where run_id=%s", (h.run_id,))
    assert not claim(db, sid)
    call(db, "tick")
    assert await h.status() == "TIMED_OUT"
    assert not one(db, "select count(*) from attempts where run_id=%s", h.run_id)
    h = await c.start(sync, "a")
    r = h.run_id
    db.execute(
        "update runs set eligible_at=now()-interval '4 min' where run_id=%s",
        (r,),
    )
    w = claim(db, sid)
    assert one(
        db,
        "select deadline_at-started_at=interval '20 min' from runs where run_id=%s",
        r,
    )
    db.execute(
        "update runs set started_at=started_at-interval '8 min',"
        "deadline_at=deadline_at-interval '8 min' where run_id=%s",
        (r,),
    )
    deadline = one(db, "select deadline_at from runs where run_id=%s", r)
    finish(db, w, command={"step_id": "s1", "handler": delete.name, "input": "a"})
    j = claim(db, sid, "async_io")
    finish(db, j, failure="temporary", retryable=True)
    assert one(db, "select deadline_at from runs where run_id=%s", r) == deadline
    db.execute("update runs set deadline_at=now() where run_id=%s", (r,))
    call(db, "tick")
    assert await h.status() == "TIMED_OUT"
    assert not claim(db, sid, "async_io")
    h = await c.start(sync, "a")
    finish(
        db,
        claim(db, sid),
        command={"step_id": "s1", "handler": "provision", "input": "a"},
    )
    j = claim(db, sid, "async_io")
    assert j["budget_ms"] == 2000
    db.execute("update runs set deadline_at=now() where run_id=%s", (h.run_id,))
    call(db, "tick")
    finish(db, j, unknown="lost")
    assert await h.status() == "NEEDS_REVIEW"
    with pytest.raises(DBAPIError):
        await c.rerun(h.run_id, idempotency_key="no")

    with pytest.raises(DBAPIError):
        await c.start(sync, "abc")
    call(
        db,
        "resolve",
        run=h.run_id,
        namespace="cloud",
        tenant="tenant",
        step="s1",
        decision=str(uuid4()),
        revision=len(events(db, h.run_id)),
        value="verified",
    )
    assert await h.status() == "TIMED_OUT"


async def test_ac307(lab: tuple[psycopg.Connection, Client]) -> None:
    db, c = lab
    handles = await asyncio.gather(
        *(c.start(sync, "abc", idempotency_key=str(i)) for i in range(10)),
    )
    r = handles[0].run_id
    assert {h.run_id for h in handles} == {r}
    assert one(db, "select count(*) from request_keys where run_id=%s", r) == 10
    assert (
        await c.start(sync, "abc", idempotency_key="short", request_ttl=0.02)
    ).run_id == r
    with pytest.raises(DBAPIError):
        await c.start(sync, "aaa")
    with pytest.raises(DBAPIError):
        await c.start(sync, "bbb", idempotency_key="0")
    denied = Client(app, "cloud", "tenant", c.engine, authorize=lambda *_: False)
    with pytest.raises(PermissionError):
        await denied.start(sync, "abc", idempotency_key="0")
    other = Client(app, "cloud", "other", c.engine)
    assert (await other.start(sync, "abc", idempotency_key="0")).run_id != r
    assert (await c.start(vm, "a")).run_id != (await c.start(vm, "a")).run_id
    with worker():
        assert await handles[0].result(12) == "abc"
        assert (await c.start(sync, "abc", idempotency_key="0")).run_id == r
        new = await c.start(sync, "abc", idempotency_key="new")
        assert new.run_id != r
        assert (
            await c.start(sync, "abc", idempotency_key="short", request_ttl=0.02)
        ).run_id == new.run_id
        assert await new.result(12) == "abc"
    print("request keys", len(handles), "active runs", len({h.run_id for h in handles}))


async def test_ac308(lab: tuple[psycopg.Connection, Client]) -> None:
    db, c = lab
    h = await c.start(batch, ["ok"] * 97 + ["bad"] * 3)
    r = h.run_id
    with worker():
        assert await h.result(30) == ["ok"] * 97 + ["failed"] * 3
    old = events(db, r)
    ids = children(db, r)
    opts = {"idempotency_key": "retry", "failed_only": True}
    a, b = await asyncio.gather(c.rerun(r, **opts), c.rerun(r, **opts))
    assert a.run_id == b.run_id
    with pytest.raises(DBAPIError):
        await c.rerun(ids[-1], idempotency_key="single")
    with worker():
        assert await a.result(15) == ["failed"] * 3
    assert (
        one(
            db,
            "select array_agg(y.source_run::text order by c.ordinal) from "
            "children c join runs y on y.run_id=c.child where parent=%s",
            a.run_id,
        )
        == ids[-3:]
    )
    assert events(db, r) == old
    assert await c.summary(r) == {"SUCCEEDED": 97, "FAILED": 3}
    assert await c.summary(a.run_id) == {"FAILED": 3}
    print("rerun", await c.summary(r), await c.summary(a.run_id))


@pytest.mark.parametrize("first", ["start", "cancel"])
async def test_ac305_barrier(
    lab: tuple[psycopg.Connection, Client],
    first: object,
) -> None:
    db, c = lab
    r = (await c.start(batch, ["vm"])).run_id
    sid = session(db)
    j = claim(db, sid)
    finish(db, j, **await activate(batch, j["input"], j["history"], r))
    z = children(db, r)[0]
    with connect() as second:
        with db.transaction():
            if first == "cancel":
                call(db, "cancel", run=r)
                assert claim(second, sid) is None
            else:
                job = claim(db, sid)
                assert job["token"]["run_id"] == z
                pending = asyncio.create_task(
                    asyncio.to_thread(call, second, "cancel", run=r),
                )
                await until(
                    lambda: one(
                        db,
                        "select cardinality(pg_blocking_pids(%s))>0",
                        second.info.backend_pid,
                    ),
                )
        if first == "start":
            assert await pending
            assert status(db, r) == "CANCELLING"
            finish(db, job, success="ok")
            call(db, "tick")
        assert status(db, r) == "CANCELLED"
        assert status(db, z) == ("SUCCEEDED" if first == "start" else "CANCELLED")


async def test_ac306_cancel_and_watchdog(
    lab: tuple[psycopg.Connection, Client],
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    # A single-slot executor exits when its only handler stops reporting progress.
    monkeypatch.setenv("QUEUECUMBER_POOLS", '{"workflow":1,"async_io":1}')
    db, c = lab
    with worker():
        h = await c.start(sync, "cancel")
        await until(
            lambda: one(
                db,
                "select count(*) from attempts where run_id=%s and step_id='s2'",
                h.run_id,
            ),
        )
        with db.transaction():
            db.execute("select 1 from runs where run_id=%s for update", (h.run_id,))
            with pytest.raises(TimeoutError):
                await c.cancel(h.run_id, timeout=0.05)
        assert await c.cancel(h.run_id)
        await until(lambda h=h: status(db, h.run_id) == "CANCELLED")
        assert any(e.get("value") == "observed" for e in events(db, h.run_id))
        for value in ("silent", "long"):
            h = await c.start(sync, value)
            await until(lambda h=h: status(db, h.run_id) == "NEEDS_REVIEW")
            assert (
                one(
                    db,
                    "select state from attempts where run_id=%s and step_id='s2'",
                    h.run_id,
                )
                == "LOST"
            )


async def test_ac306_shared_heartbeat_timeout(
    lab: tuple[psycopg.Connection, Client],
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    # A shared executor reports an unknown effect without killing other slots.
    monkeypatch.setenv(
        "QUEUECUMBER_POOLS",
        '{"shared":{"processes":1,"pools":{"workflow":1,"async_io":2}}}',
    )
    db, c = lab
    client = Client(app, "cloud", "shared-timeout", c.engine)
    with worker():
        h = await client.start(sync, "silent")
        await until(lambda: status(db, h.run_id) == "NEEDS_REVIEW")
        assert db.execute(
            "select state, message->'out'->>'unknown' from attempts "
            "where run_id=%s and step_id='s2'",
            (h.run_id,),
        ).fetchall() == [("DONE", "UNKNOWN")]


async def test_ac306_cancel_during_uncertain_retry(
    lab: tuple[psycopg.Connection, Client],
) -> None:
    db, c = lab
    r = (await c.start(vm, "retry")).run_id
    sid = session(db)
    finish(
        db,
        claim(db, sid),
        command={"step_id": "s1", "handler": delete.name, "input": "a"},
    )
    finish(db, claim(db, sid, "async_io"), unknown="lost")
    assert await c.cancel(r)
    assert status(db, r) == "NEEDS_REVIEW"
    assert not claim(db, sid, "async_io")
    call(
        db,
        "resolve",
        run=r,
        namespace="cloud",
        tenant="tenant",
        step="s1",
        decision=str(uuid4()),
        revision=len(events(db, r)),
        value="confirmed",
    )
    assert status(db, r) == "CANCELLED"


@pytest.mark.parametrize("first", ["signal", "timer"])
async def test_ac303_barrier(
    lab: tuple[psycopg.Connection, Client],
    first: object,
) -> None:
    db, c = lab
    h = await c.start(approval, "a")
    r = h.run_id
    sid = session(db)
    j = claim(db, sid)
    finish(db, j, **await activate(approval, "a", j["history"], r))
    db.execute("update timers set due_at=now() where run_id=%s", (r,))
    request = {
        "run": r,
        "namespace": "cloud",
        "tenant": "tenant",
        "schema": approval.definition["signals"][0],
        "value": {"project": "yes"},
        "id": "id",
    }
    with connect() as second:
        with db.transaction():
            if first == "signal":
                call(db, "signal", **request)
                call(second, "tick")
            else:
                call(db, "tick")
                pending = asyncio.create_task(
                    asyncio.to_thread(call, second, "signal", **request),
                )
                await until(
                    lambda: one(
                        db,
                        "select cardinality(pg_blocking_pids(%s))>0",
                        second.info.backend_pid,
                    ),
                )
        if first == "timer":
            await pending
    j = claim(db, sid)
    out = await activate(approval, "a", j["history"], r)
    assert out == {"success": "yes" if first == "signal" else "expired"}
    finish(db, j, **out)
    assert not claim(db, sid)


async def test_ac302_crash_between_starts(
    lab: tuple[psycopg.Connection, Client],
) -> None:
    db, c = lab
    h = await c.start(batch, ["wait"] * 10 + ["last"])
    r = h.run_id
    with worker() as process:
        await until(
            lambda: (
                one(
                    db,
                    "select count(*) from children c join runs y on "
                    "y.run_id=c.child where parent=%s and y.status='WAITING'",
                    r,
                )
                == 10
            ),
        )
        before = children(db, r)
        assert status(db, before[-1]) == "QUEUED"
        process.kill()
        process.wait(5)
    with worker():
        for z in before[:10]:
            await c.signal(z, Approval("accepted"), signal_id="1")
        assert await h.result(15) == ["accepted"] * 10 + ["last"]
    assert children(db, r) == before
    assert (
        one(
            db,
            "select count(*) from history where run_id=%s and "
            "data->>'event'='ChildSucceeded'",
            r,
        )
        == 11
    )


async def test_ac308_single(lab: tuple[psycopg.Connection, Client]) -> None:
    db, c = lab
    h = await c.start(batch, ["bad"])
    with worker():
        assert await h.result(10) == ["failed"]
    z = children(db, h.run_id)[0]
    target = await c.rerun(z, idempotency_key="single")
    assert (
        one(db, "select source_run::text from runs where run_id=%s", target.run_id) == z
    )
    with pytest.raises(DBAPIError):
        await c.rerun(
            h.run_id,
            idempotency_key="batch",
            failed_only=True,
        )
    with worker():
        await until(lambda: status(db, target.run_id) == "FAILED")
    assert (await c.rerun(z, idempotency_key="single")).run_id == target.run_id


@pytest.mark.parametrize("early", [True, False])
async def test_ac303_business_delivery(
    lab: tuple[psycopg.Connection, Client],
    *,
    early: bool,
) -> None:
    db, c = lab
    key = f"volume/{uuid4()}"
    assert await c.get_active_run(workflow_id=key) is None
    with pytest.raises(ActiveRunNotFound):
        await c.signal_by_workflow_id(
            workflow_id=key,
            value=Approval("ok"),
            signal_id="event",
        )
    a = await c.start(vm, "wait", workflow_id=key)
    found = await c.get_active_run(workflow_id=key)
    assert found is not None
    assert found.run_id == a.run_id

    async def send(client: Client, guard: str | None = None) -> int:
        return await client.signal_by_workflow_id(
            workflow_id=key,
            value=Approval("ok"),
            signal_id="event",
            expected_run_id=guard,
        )

    sender = [sys.executable, "-m", "tests.workflow.sender", key]
    if early:
        # Discard the first acknowledgement. Only the journal knows the recipient.
        await asyncio.to_thread(
            subprocess.run,
            sender,
            stdout=subprocess.DEVNULL,
            check=True,
            timeout=8,
        )
        seq = one(db, "select seq from signals where run_id=%s", a.run_id)
    else:
        with worker():
            await until(lambda: status(db, a.run_id) == "WAITING")
        seq = await send(c, a.run_id)
    with worker():
        assert await found.result(12) == "ok"
    assert await c.get_active_run(workflow_id=key) is None
    assert await send(c) == seq
    b = await c.start(vm, "wait", workflow_id=key)
    if early:
        ack = await asyncio.to_thread(subprocess.check_output, sender, timeout=8)
        assert int(ack) == seq
    engine = create_async_engine(c.engine.url)
    try:
        retry = Client(app, "cloud", "tenant", engine)
        assert await send(retry) == await send(retry, a.run_id) == seq
        with pytest.raises(RunChanged):
            await send(retry, b.run_id)
        with pytest.raises(RunChanged):
            await retry.signal_by_workflow_id(
                workflow_id=key,
                value=Approval("late"),
                signal_id="late",
                expected_run_id=a.run_id,
            )
        for changed in (Approval("other"), 42):
            with pytest.raises(SignalConflict):
                await retry.signal_by_workflow_id(
                    workflow_id=key,
                    value=changed,
                    signal_id="event",
                )
        assert not one(db, "select count(*) from signals where run_id=%s", b.run_id)
        assert await retry.cancel(b.run_id)
    finally:
        await engine.dispose()


async def test_ac303_scope_and_permissions(
    lab: tuple[psycopg.Connection, Client],
) -> None:
    db, c = lab
    key = f"volume/{uuid4()}"
    peers = [
        c,
        Client(app, "cloud", "other", c.engine),
        Client(app, "other", "tenant", c.engine),
    ]
    ids = []
    for peer in peers:
        assert await peer.get_active_run(workflow_id=key) is None
        h = await peer.start(vm, "wait", workflow_id=key)
        ids.append(h.run_id)
        found = await peer.get_active_run(workflow_id=key)
        assert found is not None
        assert found.run_id == h.run_id
        await peer.signal_by_workflow_id(
            workflow_id=key,
            value=Approval(h.run_id),
            signal_id="shared",
        )
    denied = Client(
        app,
        "cloud",
        "tenant",
        c.engine,
        authorize=lambda _ns, _tenant, _action, target: target != ids[0],
    )
    with pytest.raises(PermissionError):
        await denied.get_active_run(workflow_id=key)
    for event in ("shared", "new"):
        with pytest.raises(PermissionError):
            await denied.signal_by_workflow_id(
                workflow_id=key,
                value=Approval(ids[0]),
                signal_id=event,
            )
    extra = await c.start(approval, "another", workflow_id=key)
    with pytest.raises(AmbiguousActiveRun):
        await c.get_active_run(workflow_id=key)
    with pytest.raises(AmbiguousActiveRun):
        await c.signal_by_workflow_id(
            workflow_id=key,
            value=Approval("x"),
            signal_id="new",
            expected_run_id=ids[0],
        )
    assert await c.cancel(extra.run_id)
    for peer, run_id in zip(peers, ids, strict=True):
        assert one(db, "select count(*) from signals where run_id=%s", run_id) == 1
        assert await peer.cancel(run_id)


async def test_ac303_concurrent_retries(lab: tuple[psycopg.Connection, Client]) -> None:
    db, c = lab
    key = f"volume/{uuid4()}"
    h = await c.start(vm, "wait", workflow_id=key)
    with db.transaction():
        db.execute("select 1 from runs where run_id=%s for update", (h.run_id,))
        sends = [
            asyncio.create_task(
                c.signal_by_workflow_id(
                    workflow_id=key,
                    signal_id="duplicate",
                    value=Approval("ok"),
                ),
            )
            for _ in range(8)
        ]
        await until(
            lambda: one(
                db,
                "select count(*) from pg_locks where not granted "
                "and pg_backend_pid()=any(pg_blocking_pids(pid))",
            ),
        )
    seqs = await asyncio.wait_for(asyncio.gather(*sends), 8)
    assert len(set(seqs)) == 1
    assert one(db, "select count(*) from signals where run_id=%s", h.run_id) == 1
    db.execute(
        "update signal_receipts set accepted_at=now()-interval '91 days' "
        "where run_id=%s",
        (h.run_id,),
    )
    db.execute("select cleanup_category(now(),500,'receipts')")
    assert (
        one(db, "select count(*) from signal_receipts where run_id=%s", h.run_id) == 1
    )
    assert await c.cancel(h.run_id)
    db.execute("select cleanup_category(now(),500,'receipts')")
    assert not one(db, "select count(*) from signal_receipts where run_id=%s", h.run_id)


@pytest.mark.parametrize("replace", ["close", "overlap"])
async def test_ac303_recipient_lock(
    lab: tuple[psycopg.Connection, Client],
    replace: str,
) -> None:
    db, c = lab
    key = f"volume/{uuid4()}"
    first = await c.start(vm, "wait", workflow_id=key)
    with db.transaction():
        db.execute("select 1 from runs where run_id=%s for update", (first.run_id,))
        sending = asyncio.create_task(
            c.signal_by_workflow_id(
                workflow_id=key,
                value=Approval("ok"),
                signal_id="during",
                expected_run_id=first.run_id,
            ),
        )
        await until(
            lambda: one(
                db,
                "select count(*) from pg_locks where not granted "
                "and pg_backend_pid()=any(pg_blocking_pids(pid))",
            ),
        )
        if replace == "close":
            call(db, "cancel", run=first.run_id)
        second = await c.start(vm, "wait", workflow_id=key)
    with pytest.raises(RunChanged if replace == "close" else AmbiguousActiveRun):
        await asyncio.wait_for(sending, 5)
    for handle in (first, second):
        assert not one(
            db,
            "select count(*) from signals where run_id=%s",
            handle.run_id,
        )
        await c.cancel(handle.run_id)


async def test_ac303_authorized_run_changes(
    lab: tuple[psycopg.Connection, Client],
) -> None:
    db, c = lab
    key = f"volume/{uuid4()}"
    first = await c.start(vm, "wait", workflow_id=key)
    replacement = c.start_request(vm, "wait", workflow_id=key)

    def replace(ns: str, tenant: str, action: str, target: str) -> bool:
        assert (ns, tenant, action, target) == (
            "cloud",
            "tenant",
            "signal",
            first.run_id,
        )
        call(db, "cancel", run=first.run_id)
        call(db, "start", **replacement)
        return True

    guarded = Client(app, "cloud", "tenant", c.engine, authorize=replace)
    with pytest.raises(RunChanged):
        await guarded.signal_by_workflow_id(
            workflow_id=key,
            value=Approval("ok"),
            signal_id="event",
        )
    other = replacement["run"]
    assert not one(db, "select count(*) from signals where run_id=%s", other)
    assert await c.cancel(other)


async def test_ac303_unavailable_and_invalid(
    lab: tuple[psycopg.Connection, Client],
) -> None:
    db, c = lab
    key = f"volume/{uuid4()}"
    handle = await c.start(vm, "wait", workflow_id=key)
    with pytest.raises(DBAPIError, match="invalid signal"):
        await c.signal_by_workflow_id(workflow_id=key, value=1, signal_id="id")
    db.execute(
        "update runs set status='NEEDS_REVIEW' where run_id=%s",
        (handle.run_id,),
    )
    with pytest.raises(RunNotSignalable):
        await c.signal_by_workflow_id(
            workflow_id=key,
            value=Approval("ok"),
            signal_id="id",
        )
    db.execute("update runs set status='QUEUED' where run_id=%s", (handle.run_id,))
    seq = await c.signal_by_workflow_id(
        workflow_id=key,
        value=Approval("ok"),
        signal_id="id",
    )
    assert await c.signal(handle.run_id, Approval("ok"), signal_id="id") == seq
    assert await c.cancel(handle.run_id)
