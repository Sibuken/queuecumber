"""Bounded barriers observed through direct SQL and the Rust probes."""

import json
import sys
import time
from http.client import HTTPConnection

from tests.support.postgres import call as apply
from tests.support.postgres import connect
from tests.support.runtime import start


def wait(fn, seconds: float = 12):
    until = time.monotonic() + seconds
    while time.monotonic() < until:
        if result := fn():
            return result
        time.sleep(0.04)
    raise TimeoutError(sys.argv[1:])


def health(node: str, code: str = "200", path: str = "readyz") -> str:
    def get():
        http = HTTPConnection("worker-" + node, 8080, timeout=1)
        try:
            http.request("GET", "/" + path)
            response = http.getresponse()
            body = response.read().decode()
            return (body or "ok") if response.status == int(code) else None
        except OSError:
            return None
        finally:
            http.close()

    return wait(get)


def one(q, *params):
    row = db.execute(q, params).fetchone()
    return row[0] if row else None


def state(r):
    return one("select status from runs where run_id=%s", r)


def running(r):
    return one(
        "select token from attempts where run_id=%s and state='RUNNING' and step_id<>''",
        r,
    )


def success(r, build):
    wait(lambda: state(r) == "SUCCEEDED")
    assert one("select build from attempts where run_id=%s and step_id<>''", r) == build


def run(action, *args):
    match action:
        case "health":
            return health(*args)
        case "session":
            return one(
                "select id::text from worker_sessions where node=%s order by registered_at desc limit 1",
                *args,
            )
        case "generation":
            return one("select generation from deployments")
        case "mode":
            return wait(
                lambda: (
                    one("select mode from worker_sessions where id=%s", args[0])
                    == args[1]
                )
            )
        case "start":
            return start(db, args[0])
        case "running":
            r = start(db, args[0])
            wait(lambda: running(r))
            return r
        case "success":
            success(*args)
        case "mixed":
            cpu = start(db, "cpu")
            stuck = start(db, "hang")
            wait(lambda: running(cpu) and running(stuck))
            then = time.monotonic()
            ping = start(db, "fast")
            success(ping, "a")
            elapsed = time.monotonic() - then
            assert running(cpu) and running(stuck)
            assert health("a", "200", "livez")
            success(cpu, "a")
            health("a")
            for value in ("blocking", "private"):
                success(start(db, value), "a")
            assert (
                one(
                    "select count(*) from attempts where run_id=%s and step_id='s1'",
                    stuck,
                )
                == 1
            )
            return dict(stuck=stuck, latency_ms=elapsed * 1000)
        case "offline":
            health("a", "503")
            health("a", "200", "startupz")
            health("a", "200", "livez")
            r = start(db, "offline")
            wait(
                lambda: one(
                    "select lease_until+interval '1 second'<clock_timestamp() from attempts where run_id=%s and step_id='s1'",
                    args[0],
                ),
                40,
            )
            assert not one("select count(*) from attempts where run_id=%s", r)
            assert state(r) == "QUEUED"
            health("a", "200", "livez")
            return r
        case "stale":
            r = args[0]
            wait(lambda: state(r) == "NEEDS_REVIEW")
            token, sid, base = db.execute(
                "select token,session_id::text,base_revision from attempts where run_id=%s and step_id='s1'",
                (r,),
            ).fetchone()
            reply = apply(
                db,
                "finish",
                session=sid,
                token=token,
                base=base,
                out={"success": "late"},
            )
            assert reply["status"] == "STALE"
            assert (
                one("select count(*) from attempts where run_id=%s and step_id='s1'", r)
                == 1
            )
        case "timer":
            r = start(db, "timer")
            wait(
                lambda: one("select 1 from timers where run_id=%s and state='ARMED'", r)
            )
            return r
        case "renewed":
            r = args[0]
            wait(
                lambda: one(
                    "select a.lease_until>h.at+interval '33 seconds' from attempts a join history h using(run_id) where a.run_id=%s and a.step_id='s1' and h.seq=2",
                    r,
                )
            )
            assert running(r)
        case "switch":
            r, timer = args
            success(timer, "b")
            success(start(db, "after"), "b")
            assert running(r)
            assert not one(
                "select count(*) from attempts where generation=(select generation from deployments) and build='a'"
            )
            assert (
                one(
                    "select count(*) from attempts where run_id=%s and step_id='s2'",
                    timer,
                )
                == 1
            )
        case "expire":
            # Accelerate expiry only after the owner container is gone.
            assert running(args[0])
            db.execute(
                "update attempts set lease_until=clock_timestamp() where run_id=%s and state='RUNNING'",
                args,
            )
        case "sessions":
            return db.execute(
                "select node,build,mode,ready,slots from worker_sessions order by registered_at"
            ).fetchall()
        case _:
            raise ValueError(action)


if __name__ == "__main__":
    with connect() as db:
        print(json.dumps(run(*sys.argv[1:])))
