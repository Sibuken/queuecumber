# SPDX-FileCopyrightText: Queuecumber contributors

"""One bounded barrier in an isolated Compose project. No Docker access here."""

import asyncio
import json
import os
import sys
import time
from pathlib import Path
from typing import TYPE_CHECKING, Any, LiteralString
from uuid import uuid4

import psycopg
from psycopg.types.json import Jsonb
from sqlalchemy import text
from sqlalchemy.ext.asyncio import AsyncSession, create_async_engine

from examples.lab.fakecloud import FakeCloud
from examples.snapshot import SnapshotRequest, app, prepare_snapshot, recover, review
from queuecumber import Client

if TYPE_CHECKING:
    from collections.abc import Callable

fixture = json.loads(Path("tests/recovery/snapshot.json").read_text())
dsn = os.environ["QUEUECUMBER_LISTEN_DSN"]
cloud = FakeCloud()


def until(fn: Callable, seconds: float = 15) -> object:
    """Poll until the condition holds or the deadline expires."""
    end = time.monotonic() + seconds
    while time.monotonic() < end:
        result = fn()
        if result:
            return result
        time.sleep(0.04)
    raise TimeoutError(fn.__name__)


# The selected SQL column determines the type.
def scalar(query: LiteralString, *params: object) -> Any:  # noqa: ANN401
    """Read one scalar from the journal."""
    return db.execute(query, params).fetchone()[0]


async def submit(mode: str, *, rollback: bool = False) -> str:
    """Submit a workflow to the test journal."""
    engine = create_async_engine(dsn.replace("postgresql:", "postgresql+psycopg:"))
    params = fixture["start"]
    client = Client(app, params["namespace"], params["tenant_id"], engine)
    fn = {"safe": recover, "review": review}.get(mode, prepare_snapshot)
    key = params["idempotency_key"] if mode == "timer" else str(uuid4())
    async with AsyncSession(engine) as session:
        await session.execute(
            text("insert into public.business values (:key)"),
            {"key": key},
        )
        h = await client.start(
            fn,
            SnapshotRequest(**params["input"]),
            workflow_id=key,
            idempotency_key=key,
            session=session,
        )
        if rollback:
            await session.rollback()
        else:
            await session.commit()
    await engine.dispose()
    return h.run_id


def begin(mode: str) -> None:
    """Prepare the initial recovery state."""
    until(
        lambda: scalar(
            "select count(distinct node)=2 from worker_sessions where node in "
            "('a','b') and expires_at>clock_timestamp()",
        ),
    )
    cloud.request("reset", hold=mode in ("safe", "review"))
    if mode == "timer":
        with psycopg.connect(dsn, autocommit=True) as observer:
            observer.execute("listen queuecumber_ready")
            r = asyncio.run(submit(mode, rollback=True))
            assert not list(observer.notifies(timeout=0.25, stop_after=1))
            assert not scalar("select count(*) from runs where run_id=%s", r)
            assert not scalar("select count(*) from commands where run_id=%s", r)
            assert cloud.request("stats")["create_calls"] == 0
    before = time.monotonic()
    run = asyncio.run(submit(mode))
    if mode in ("safe", "review"):
        until(lambda: cloud.request("stats")["create_calls"] == 1)
        assert scalar(
            "select state='RUNNING' from attempts where run_id=%s and step_id='s1'",
            run,
        )
        assert not scalar(
            "select count(*) from history where run_id=%s and "
            "data->>'event'='ActivitySucceeded'",
            run,
        )
    else:
        until(
            lambda: scalar(
                "select exists(select from timers where run_id=%s and "
                "step_id='s3' and state='ARMED' and due_at>clock_timestamp())",
                run,
            ),
        )
        if mode == "timer":
            assert time.monotonic() - before < 5
    print(run)


def end(mode: str, r: str) -> None:
    """Verify the final recovery state."""
    if mode in ("safe", "review"):
        cloud.request("release")
    else:
        assert scalar(
            "select due_at>clock_timestamp() from timers where run_id=%s and "
            "step_id='s3'",
            r,
        )
    db.execute(
        "update worker_sessions set active=true where node='b' and "
        "expires_at>clock_timestamp()",
    )
    db.execute("notify queuecumber_ready")
    if mode == "review":
        until(
            lambda: scalar("select status='NEEDS_REVIEW' from runs where run_id=%s", r),
            42,
        )
        assert cloud.request("stats")["create_calls"] == 1
        decision = {
            "run": r,
            "step": "s1",
            "namespace": "cloud",
            "tenant": "project-1",
            "decision": str(uuid4()),
            "revision": scalar("select revision from runs where run_id=%s", r),
            "value": "snap-42",
        }
        for _ in range(2):
            assert scalar("select apply('resolve',%s)", Jsonb(decision))
        assert (
            scalar(
                "select count(*) from history where run_id=%s "
                "and data->>'event'='Resolved'",
                r,
            )
            == 1
        )
    until(lambda: scalar("select status='SUCCEEDED' from runs where run_id=%s", r), 45)
    status, result, revision = db.execute(
        "select status,result,revision from runs where run_id=%s",
        (r,),
    ).fetchone()
    history = db.execute(
        "select seq,data,at from history where run_id=%s order by seq",
        (r,),
    ).fetchall()
    attempts = db.execute(
        "select token,session_id,node,base_revision,state from attempts join "
        "worker_sessions on id=session_id where run_id=%s order by "
        "base_revision,epoch",
        (r,),
    ).fetchall()
    stats = cloud.request("stats")
    calls = stats.pop("log")
    observed = dict(
        status=status,
        result=result,
        **stats,
        accepted_terminal_events=sum(
            e["event"] == "WorkflowSucceeded" for _, e, _ in history
        ),
        live_leases=scalar(
            "select count(*) from attempts where run_id=%s and state='RUNNING'",
            r,
        ),
        open_commands=scalar(
            "select count(*) from commands where run_id=%s and state in "
            "('READY','CLAIMED')",
            r,
        ),
    )
    print(
        json.dumps(
            {
                "run": r,
                "attempts": attempts,
                "history": history,
                "observed": observed,
                "calls": calls,
                "due_at": scalar("select min(due_at) from timers where run_id=%s", r),
                "resolutions": scalar(
                    "select count(*) from history where run_id=%s "
                    "and data->>'event'='Resolved'",
                    r,
                ),
            },
            default=str,
        ),
    )
    assert [s for s, _, _ in history] == list(range(1, revision + 1))
    assert {node for _, _, node, _, _ in attempts} == {"a", "b"}
    if mode in ("review", "safe"):
        assert observed == dict(
            fixture["expected"],
            status_calls=0,
            create_calls=2 if mode == "safe" else 1,
        )
        if mode == "safe":
            assert calls[0]["key"]
            assert calls[0]["key"] == calls[1]["key"]
        else:
            assert calls[0]["key"] is None
    else:
        assert observed == fixture["expected"]
        assert [e for _, e, _ in history] == fixture["expected_projection"]
        assert scalar(
            "select h.at>=t.due_at from history h join timers t using(run_id) "
            "where h.run_id=%s and data->>'event'='TimerFired'",
            r,
        )
        assert scalar(
            "select h.at>=t.due_at from history h join timers t using(run_id) "
            "where h.run_id=%s and data->>'step_id'='s4' and "
            "data->>'event'='CommandRecorded'",
            r,
        )
        assert [
            (t["step_id"], node) for t, _, node, _, _ in attempts if t["step_id"]
        ] == ([("s1", "a")] if mode == "before" else []) + [
            ("s1", "a"),
            ("s2", "a"),
            ("s4", "b"),
        ]


if __name__ == "__main__":
    with psycopg.connect(
        dsn,
        autocommit=True,
        options="-c search_path=queuecumber,public -c statement_timeout=5000",
    ) as db:
        match sys.argv[1:]:
            case ["begin", mode]:
                begin(mode)
            case ["end", mode, run]:
                end(mode, run)
            case ["clean"]:
                db.execute(
                    "update worker_sessions set expires_at=clock_timestamp(),"
                    "active=false",
                )
            case _:
                msg = "phase"
                raise ValueError(msg)
