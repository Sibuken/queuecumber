import asyncio
import json
import os
import subprocess
import threading
import time
from concurrent.futures import ThreadPoolExecutor
from http.server import BaseHTTPRequestHandler, HTTPServer
from urllib.request import urlopen
from uuid import uuid4

import psycopg
import pytest


def db():
    return psycopg.connect(
        os.environ["QUEUECUMBER_LISTEN_DSN"],
        autocommit=True,
        options="-c search_path=queuecumber,public -c statement_timeout=5000",
    )


def start(c, name="cloud.prepare_snapshot.v1"):
    r = str(uuid4())
    c.execute(
        """select apply('start',jsonb_build_object('run',%s::text,'key',%s::text,'namespace','cloud','tenant','t','workflow',%s::text,'input','{"volume_id":"a"}'::jsonb))""",
        (r, r, name),
    )
    return r


def wait(fn):
    for _ in range(300):
        if result := fn():
            return result
        time.sleep(0.05)
    pytest.fail("deadline")


def test_ac601_context():
    from queuecumber.diagnostics import buffer, context, log

    async def work(tag):
        with context(tag, tag, "task", "step"):
            for i in range(1000):
                await asyncio.sleep(0)
                log(tag + "-" + str(i) + "-" + "x" * 350 + " password=do-not-log")
            await asyncio.to_thread(log, tag + "-thread")
        log("orphan")

    async def both():
        await asyncio.gather(work("a"), work("b"))

    asyncio.run(both())
    for tag in "ab":
        rows, gaps = buffer(tag)
        assert (
            gaps and 0 < len(rows) <= 500 and len(json.dumps(rows).encode()) <= 262144
        )
        assert rows[-1]["message"] == tag + "-thread"
        assert all(
            r["message"].startswith(tag + "-") and "do-not-log" not in r["message"]
            for r in rows
        )


def test_ac602_traces_and_ac601_outage(tmp_path):
    traces = []

    class Sink(BaseHTTPRequestHandler):
        def do_POST(self):
            traces.extend(
                json.loads(self.rfile.read(int(self.headers["Content-Length"])))[
                    "resourceSpans"
                ][0]["scopeSpans"][0]["spans"]
            )
            self.send_response(200)
            self.end_headers()

    with (
        HTTPServer(("127.0.0.1", 0), Sink) as sink,
        db() as c,
        open(tmp_path / "out", "w") as out,
    ):
        threading.Thread(target=sink.serve_forever, daemon=True).start()
        p = subprocess.Popen(
            ["queuecumber", "worker", "start"],
            stdout=out,
            env=os.environ
            | dict(
                OTEL_EXPORTER_OTLP_TRACES_ENDPOINT=f"http://127.0.0.1:{sink.server_port}/v1/traces"
            ),
        )
        try:

            def complete(r):
                return c.execute(
                    "select 1 from runs where run_id=%s and status='SUCCEEDED'", (r,)
                ).fetchone()

            r = start(c, "cloud.noisy.v1")
            wait(lambda: complete(r))
            ids = c.execute(
                "select attempt_id,trace_id from attempts where run_id=%s and step_id='s1' order by epoch",
                (r,),
            ).fetchall()
            assert len(ids) == 2

            def spans():
                return {s["traceId"]: s for s in traces}

            wait(lambda: all(i in spans() for _, i in ids))
            assert spans()[ids[1][1]]["links"][0]["traceId"] == ids[0][1]
            assert any(s["name"] == "activation" for s in traces)
            row = wait(
                lambda: c.execute(
                    "select incomplete,jsonb_array_length(entries),octet_length(entries::text) from log_buffers where attempt_id=%s and incomplete",
                    (ids[1][0],),
                ).fetchone()
            )
            assert row[0] and row[1] <= 500 and row[2] <= 262144
            sink.shutdown()
            sink.server_close()
            with db() as lock, lock.transaction():
                lock.execute("lock table log_buffers in access exclusive mode")
                a, b = start(c, "cloud.noisy.v1"), start(c, "cloud.noisy.v1")
                wait(lambda: complete(a) and complete(b))
            metrics = (
                urlopen("http://127.0.0.1:8080/metrics", timeout=3).read().decode()
            )
            assert r not in metrics
            for name in "queue_depth queue_age_seconds dispatch_seconds timer_lag_seconds leases retries busy_slots failures loop_blocks drain_seconds cleanup_lag_seconds log_drops".split():
                assert "queuecumber_" + name in metrics
            assert "do-not-log" not in (tmp_path / "out").read_text()
        finally:
            p.terminate()
            p.wait(timeout=12)


def test_ac603_retention():
    with db() as c:
        parent, child, expired, failed, review = [start(c) for _ in range(5)]
        c.execute(
            "insert into children(parent,child,path) values(%s,%s,'s1')",
            (parent, child),
        )
        c.execute(
            "update runs set status='SUCCEEDED',closed_at='2025-01-01' where run_id in (%s,%s)",
            (child, expired),
        )
        c.execute(
            "update runs set status='FAILED',closed_at='2025-01-01' where run_id=%s",
            (failed,),
        )
        c.execute("update runs set status='NEEDS_REVIEW' where run_id=%s", (review,))

        def clean(t):
            with db() as other:
                return other.execute("select cleanup(%s,1)", (t,)).fetchone()

        def exists(r):
            return c.execute(
                "select count(*) from history where run_id=%s", (r,)
            ).fetchone()[0]

        clean("2025-01-07 23:59:59Z")
        assert exists(expired)
        with ThreadPoolExecutor(2) as pool:
            jobs = [pool.submit(clean, "2025-01-08") for _ in range(2)]
            old = c.execute(
                "select request from request_keys where run_id=%s", (expired,)
            ).fetchone()[0]
            assert c.execute(
                "select apply('start',%s)",
                (psycopg.types.json.Jsonb(old | dict(run=str(uuid4()))),),
            ).fetchone() == (expired,)
            for j in jobs:
                j.result()
        assert (
            not exists(expired) and exists(child) and exists(review) and exists(failed)
        )
        clean("2025-01-31")
        assert not exists(failed) and exists(child)


def test_ac605_actual_graph():
    with db() as c:
        run = c.execute(
            "select run_id from runs where workflow='cloud.noisy.v1' and status='SUCCEEDED' limit 1"
        ).fetchone()[0]
        rows = dict(
            c.execute(
                "select step_id,intervals from execution_graph where run_id=%s", (run,)
            ).fetchall()
        )
        assert [x["kind"] for x in rows["s1"]] == [
            "QUEUED",
            "RUNNING",
            "RETRY_WAIT",
            "QUEUED",
            "RUNNING",
        ]
        assert rows["s2"][0]["kind"] == "TIMER"
        assert len({i["attempt_id"] for i in rows["s1"] if i["kind"] == "RUNNING"}) == 2


def test_ac603_independent_log_expiry():
    with db() as c, c.transaction(force_rollback=True):
        aid = uuid4()
        r = start(c)
        c.execute(
            """insert into attempts(attempt_id,run_id,step_id,lease_until,attempt_deadline,token,state,ended_at)
        values(%s,%s,'',now(),now(),'{}','DONE','2025-01-01')""",
            (aid, r),
        )
        c.execute("insert into log_buffers values(%s,now(),false,'[]',null)", (aid,))
        c.execute("select cleanup('2025-01-03T23:59:59Z',50)")
        assert c.execute(
            "select 1 from log_buffers where attempt_id=%s", (aid,)
        ).fetchone()
        c.execute("select cleanup('2025-01-04T00:00:00Z',50)")
        assert not c.execute(
            "select 1 from log_buffers where attempt_id=%s", (aid,)
        ).fetchone()
        assert c.execute("select 1 from history where run_id=%s", (r,)).fetchone()


@pytest.mark.parametrize("outcome,days", [("CANCELLED", 7), ("TIMED_OUT", 30)])
def test_ac603_deadlines(outcome, days):
    with db() as c, c.transaction(force_rollback=True):
        r = start(c)
        c.execute(
            "update runs set status=%s,closed_at='2025-01-01' where run_id=%s",
            (outcome, r),
        )
        for delta, expected in [("-1 microsecond", True), ("0 seconds", False)]:
            c.execute(
                "select cleanup('2025-01-01'::timestamptz+%s*interval '1 day'+%s::interval,50)",
                (days, delta),
            )
            assert (
                bool(
                    c.execute("select 1 from history where run_id=%s", (r,)).fetchone()
                )
                == expected
            )
