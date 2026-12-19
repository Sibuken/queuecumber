import os
from uuid import uuid4
from concurrent.futures import ThreadPoolExecutor
from threading import Barrier
import pytest
import psycopg
from psycopg.types.json import Jsonb


def connect():
    return psycopg.connect(
        os.environ["QUEUECUMBER_LISTEN_DSN"],
        autocommit=True,
        options="-c search_path=queuecumber,public -c statement_timeout=5000",
    )


def op(c, action, **j):
    return c.execute("select runtime(%s,%s)", (action, Jsonb(j))).fetchone()[0]


def apply(c, action, **j):
    return c.execute("select apply(%s,%s)", (action, Jsonb(j))).fetchone()[0]


def start(c, value="ping"):
    return apply(
        c,
        "start",
        namespace="cloud",
        tenant="test",
        workflow="cloud.work.v1",
        run=str(uuid4()),
        key=str(uuid4()),
        input=value,
    )


def test_ac204_ac205_commands():
    with connect() as db, db.transaction(force_rollback=True):
        sid = str(uuid4())
        request = dict(group="cloud", build="next", generation=1, key="abc")
        op(db, "register", session=sid, build="next", node="next", slots={})
        with pytest.raises(psycopg.Error), db.transaction():
            op(db, "activate", **request)
        slots = dict(workflow=1, async_io=1, isolated=1, blocking_io=1)
        op(db, "pulse", session=sid, slots=slots, ready=True)
        assert op(db, "activate", **request) == 2
        assert op(db, "activate", **request) == 2
        with pytest.raises(psycopg.Error), db.transaction():
            op(db, "activate", **(request | dict(key="new")))
        with pytest.raises(psycopg.Error), db.transaction():
            op(db, "activate", **(request | dict(build="other")))
        for _ in range(2):
            assert op(db, "drain", session=sid, generation=2) == "DRAINING"
        assert not apply(db, "claim", session=sid, pool="workflow")


def test_ac204_claim_barrier():
    with connect() as c:
        sid, other = str(uuid4()), str(uuid4())
        slots = dict(workflow=1, async_io=1, isolated=1, blocking_io=1)
        for s, b in ((sid, "001"), (other, "other")):
            op(c, "register", session=s, build=b, node="race", slots=slots, ready=True)
        r = start(c)
        barrier = Barrier(2, timeout=4)

        def switch():
            with connect() as db:
                barrier.wait()
                return op(
                    db,
                    "activate",
                    group="cloud",
                    build="other",
                    generation=1,
                    key="race",
                )

        with ThreadPoolExecutor(1) as pool:
            with c.transaction():
                first = apply(c, "claim", session=sid, pool="workflow")
                future = pool.submit(switch)
                barrier.wait()
                assert first["token"]["run_id"] == r
            assert future.result(timeout=5) == 2
        assert (
            apply(
                c,
                "finish",
                session=sid,
                token=first["token"],
                base=first["base"],
                out=dict(success="ok"),
            )["status"]
            == "COMMITTED"
        )
        r = start(c)
        assert not apply(c, "claim", session=sid, pool="workflow")
        second = apply(c, "claim", session=other, pool="workflow")
        assert second["token"]["epoch"] == 1
        apply(c, "cancel", run=r)
        c.execute(
            "update worker_sessions set active=false,expires_at=clock_timestamp() where node='race'"
        )


def test_ac203_expired_and_deleted_registration():
    with connect() as db, db.transaction(force_rollback=True):
        sid = str(uuid4())
        build = db.execute("select build from deployments").fetchone()[0]
        op(
            db,
            "register",
            session=sid,
            build=build,
            node="gone",
            slots={"workflow": 1},
            ready=True,
        )
        r = start(db)
        db.execute(
            "update worker_sessions set expires_at=clock_timestamp() where id=%s",
            (sid,),
        )
        assert not apply(db, "claim", session=sid, pool="workflow")
        db.execute("delete from worker_sessions where id=%s", (sid,))
        assert not apply(db, "claim", session=sid, pool="workflow")
        assert db.execute(
            "select epoch from steps where run_id=%s", (r,)
        ).fetchone() == (0,)
