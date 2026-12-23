# SPDX-FileCopyrightText: Queuecumber contributors

"""Verify trace links, buffered logs and retention deadlines."""

import asyncio
import json
import os
import subprocess
import threading
import time
from concurrent.futures import ThreadPoolExecutor
from contextlib import contextmanager
from http.server import BaseHTTPRequestHandler, HTTPServer
from typing import TYPE_CHECKING
from urllib.request import urlopen
from uuid import uuid4

import psycopg
import pytest

from queuecumber import diagnostics
from queuecumber.diagnostics import context, log

if TYPE_CHECKING:
    from collections.abc import Callable, Iterator
    from pathlib import Path


def db() -> psycopg.Connection:
    """Open the test journal."""
    return psycopg.connect(
        os.environ["QUEUECUMBER_LISTEN_DSN"],
        autocommit=True,
        options="-c search_path=queuecumber,public -c statement_timeout=5000",
    )


def start(c: psycopg.Connection, name: str = "cloud.prepare_snapshot.v1") -> str:
    """Submit work to the test deployment."""
    r = str(uuid4())
    c.execute(
        """
            select apply('start',jsonb_build_object('run',%s::text,'key',%s::text,
                'namespace','cloud','tenant','t','workflow',%s::text,'input',
                '{"volume_id":"a"}'::jsonb))
            """,
        (r, r, name),
    )
    return r


def wait[T](fn: Callable[[], T | None]) -> T:
    """Poll a condition until it succeeds or times out."""
    for _ in range(300):
        if result := fn():
            return result
        time.sleep(0.05)
    pytest.fail("deadline")


def test_ac601_context(monkeypatch: pytest.MonkeyPatch) -> None:
    events: list[dict] = []
    monkeypatch.setattr(diagnostics, "_emit", events.append)

    async def work(tag: str) -> None:
        with context(tag, tag, "task", "step"):
            for i in range(1000):
                await asyncio.sleep(0)
                log(tag + "-" + str(i) + "-" + "x" * 350 + " password=do-not-log")
            await asyncio.to_thread(log, tag + "-thread")
        log("orphan")

    async def both() -> None:
        await asyncio.gather(work("a"), work("b"))

    asyncio.run(both())
    assert len(events) == 2004
    for tag in "ab":
        rows = [e for e in events if e["attempt_id"] == tag and "message" in e]
        assert len(rows) == 1001
        assert rows[-1]["message"] == tag + "-thread"
        assert all(
            r["message"].startswith(tag + "-") and "do-not-log" not in r["message"]
            for r in rows
        )


@contextmanager
def _log_storage(c: psycopg.Connection, *, enabled: bool) -> Iterator[None]:
    if enabled:
        yield
        return
    original = c.execute("select log_max_bytes from retention").fetchone()
    assert original
    c.execute("update retention set log_max_bytes=0")
    try:
        yield
    finally:
        c.execute("update retention set log_max_bytes=%s", original)


def _check_stdout(tmp_path: Path, run: str) -> None:
    stdout = (tmp_path / "out").read_text()
    assert "do-not-log" not in stdout
    assert "[redacted]" in stdout
    assert any(
        json.loads(line).get("run_id") == run
        for line in stdout.splitlines()
        if line.startswith("{") and line.endswith("}")
    )


def test_ac601_invalid_worker_log_setting() -> None:
    result = subprocess.run(
        ["queuecumber", "worker", "start"],
        env=os.environ | {"QUEUECUMBER_LOG_STORAGE_ENABLED": "flase"},
        capture_output=True,
        check=False,
        timeout=5,
    )
    assert result.returncode != 0
    assert b"QUEUECUMBER_LOG_STORAGE_ENABLED" in result.stderr


@pytest.mark.parametrize(
    ("journal", "worker_setting"),
    [(True, "false"), (True, None), (False, "true")],
)
def test_ac602_traces_and_ac601_outage(
    tmp_path: Path,
    worker_setting: str | None,
    *,
    journal: bool,
) -> None:
    traces = []
    env = os.environ.copy()
    if worker_setting is None:
        env.pop("QUEUECUMBER_LOG_STORAGE_ENABLED", None)
    else:
        env["QUEUECUMBER_LOG_STORAGE_ENABLED"] = worker_setting

    class Sink(BaseHTTPRequestHandler):
        def do_POST(self) -> None:
            traces.extend(
                json.loads(self.rfile.read(int(self.headers["Content-Length"])))[
                    "resourceSpans"
                ][0]["scopeSpans"][0]["spans"],
            )
            self.send_response(200)
            self.end_headers()

    with (
        HTTPServer(("127.0.0.1", 0), Sink) as sink,
        db() as c,
        _log_storage(c, enabled=journal),
        (tmp_path / "out").open("w") as out,
    ):
        threading.Thread(target=sink.serve_forever, daemon=True).start()
        p = subprocess.Popen(
            ["queuecumber", "worker", "start"],
            stdout=out,
            env=env
            | {
                "OTEL_EXPORTER_OTLP_TRACES_ENDPOINT": f"http://127.0.0.1:{sink.server_port}/v1/traces",
            },
        )
        try:

            def complete(r: str) -> object:
                return c.execute(
                    "select 1 from runs where run_id=%s and status='SUCCEEDED'",
                    (r,),
                ).fetchone()

            r = start(c, "cloud.noisy.v1")
            wait(lambda: complete(r))
            assert c.execute("select log_max_bytes>0 from retention").fetchone() == (
                journal,
            )
            ids = c.execute(
                "select attempt_id,trace_id from attempts where run_id=%s and "
                "step_id='s1' order by epoch",
                (r,),
            ).fetchall()
            assert len(ids) == 2

            def spans() -> dict:
                return {s["traceId"]: s for s in traces}

            wait(lambda: all(i in spans() for _, i in ids))
            assert spans()[ids[1][1]]["links"][0]["traceId"] == ids[0][1]
            assert any(s["name"] == "activation" for s in traces)
            _check_stdout(tmp_path, r)
            if not journal or worker_setting == "false":
                sink.shutdown()
                metrics = urlopen("http://127.0.0.1:8080/metrics", timeout=3).read()
                assert (
                    b'queuecumber_postgres_sql_seconds_count{operation="log_batch"} 0'
                    in metrics.splitlines()
                )
                p.terminate()
                p.wait(timeout=12)
                assert c.execute(
                    "select count(*) from log_buffers join attempts using (attempt_id)"
                    " where run_id=%s",
                    (r,),
                ).fetchone() == (0,)
                return
            row = wait(
                lambda: c.execute(
                    "select incomplete,jsonb_array_length(entries),"
                    "octet_length(entries::text) from log_buffers where "
                    "attempt_id=%s and incomplete",
                    (ids[1][0],),
                ).fetchone(),
            )
            assert row[0]
            assert row[1] > 0
            assert row[1] <= 500
            assert row[2] <= 262144
            sink.shutdown()
            sink.server_close()
            with db() as lock, lock.transaction():
                lock.execute("lock table log_buffers in access exclusive mode")
                a, b = start(c, "cloud.noisy.v1"), start(c, "cloud.noisy.v1")
                wait(lambda: complete(a) and complete(b))
            # The log writer must recover for both runs after a blocked flush.
            wait(
                lambda: (
                    c.execute(
                        "select count(distinct run_id) from log_buffers "
                        "join attempts using (attempt_id) where run_id in (%s,%s) "
                        "and jsonb_array_length(entries)>0",
                        (a, b),
                    ).fetchone()
                    == (2,)
                ),
            )
            metrics = (
                urlopen("http://127.0.0.1:8080/metrics", timeout=3).read().decode()
            )
            assert r not in metrics
            assert "queuecumber_coordinator 1" in metrics.splitlines()
            for name in [
                "queue_depth",
                "queue_age_seconds",
                "dispatch_seconds",
                "timer_lag_seconds",
                "leases",
                "retries",
                "busy_slots",
                "failures",
                "loop_blocks",
                "drain_seconds",
                "cleanup_lag_seconds",
                "log_drops",
                "log_storage_bytes",
                "log_storage_max_bytes",
                "log_evictions_total",
            ]:
                assert "queuecumber_" + name in metrics
        finally:
            p.terminate()
            p.wait(timeout=12)


@pytest.mark.parametrize("blocked", ["request_keys", "audit"])
def test_ac603_coordinator_drains_keys(blocked: str) -> None:
    """A second batch must run before the normal one-minute cleanup interval."""
    tenant = str(uuid4())
    with db() as c:
        c.execute(
            """
            insert into request_keys(
                namespace, tenant, workflow, key, request, run_id, expires_at
            )
            select 'cloud',%s,'cloud.prepare_snapshot.v1',i::text,'{}',
                   gen_random_uuid(),now()-interval '1 day'
            from generate_series(1,201) i
            """,
            (tenant,),
        )

        def drained() -> bool:
            return not c.execute(
                "select 1 from request_keys where tenant=%s",
                (tenant,),
            ).fetchone()

        def metrics() -> bytes:
            return urlopen("http://127.0.0.1:8080/metrics", timeout=3).read()

        worker = None
        try:
            with c.transaction():
                # A timeout in cleanup must not suppress the shared metrics.
                if blocked == "audit":
                    # Block cleanup writes while allowing apply() to resolve
                    # the audit row type during worker registration.
                    c.execute("lock table audit in share mode")
                else:
                    c.execute("lock table request_keys in access exclusive mode")
                worker = subprocess.Popen(
                    ["queuecumber", "worker", "start"],
                    stdout=subprocess.DEVNULL,
                )
                wait(
                    lambda: c.execute(
                        "select 1 from worker_sessions where sampled_at>=now() "
                        "and metrics ? 'queue_depth' "
                        "and metrics->>'cleanup_failed'='1'",
                    ).fetchone(),
                )

                if blocked == "audit":
                    # A blocked audit pass cannot roll back either key batch.
                    wait(drained)
                    c.execute("lock table log_buffers in access exclusive mode")
                    wait(lambda: b"queuecumber_queue_depth " not in metrics())
                    assert b"queuecumber_cleanup_failed 1\n" in metrics()

            wait(drained)
            wait(lambda: b"queuecumber_cleanup_failed 0\n" in metrics())
            # Retrying the blocked audit must not rescan the drained keys
            # and replace the lag of the final batch with an empty sample.
            lag = metrics().split(b"queuecumber_cleanup_keys_lag_seconds ")[1]
            assert float(lag.splitlines()[0]) >= 86400
        finally:
            if worker is not None:
                worker.terminate()
                worker.wait(timeout=12)


@pytest.mark.parametrize(
    "category",
    ["history", "logs", "keys", "receipts", "audit", "mixed"],
)
def test_ac603_cleanup_batch(category: str) -> None:
    with db() as c, c.transaction(force_rollback=True):
        for _ in range(3):
            r = start(c)
            if category in ("history", "mixed"):
                c.execute(
                    "update runs set status='SUCCEEDED',closed_at='2024-01-01' "
                    "where run_id=%s",
                    (r,),
                )
            if category in ("logs", "mixed"):
                aid = uuid4()
                c.execute(
                    "insert into attempts(attempt_id,run_id,step_id,lease_until,"
                    "attempt_deadline,token,state,ended_at) "
                    "values(%s,%s,'',now(),now(),'{}','DONE','2024-01-05')",
                    (aid, r),
                )
                c.execute("insert into log_buffers(attempt_id) values (%s)", (aid,))
            if category in ("keys", "mixed"):
                c.execute(
                    "update request_keys set expires_at='2024-01-08' where run_id=%s",
                    (r,),
                )
            if category in ("receipts", "mixed"):
                c.execute(
                    "insert into audit(decision,at,request_hashes) "
                    "values(gen_random_uuid(),'2024-01-08'::date-90,'{}')",
                )
            if category in ("audit", "mixed"):
                c.execute(
                    "insert into audit(decision,at) "
                    "values(gen_random_uuid(),'2024-01-08'::date-365)",
                )
        for count in (2, 1, 0):
            purged, full, metrics = c.execute(
                "select * from cleanup_batch('2024-01-09',2)",
            ).fetchone()
            assert purged == (count if category in ("history", "mixed") else 0)
            assert full is (count == 2)
            assert metrics["cleanup_batch_full"] == int(full)
            for name in ("keys", "logs", "receipts", "audit"):
                lag = 86400 if count and category in (name, "mixed") else 0
                assert metrics[f"cleanup_{name}_lag_seconds"] == lag


def test_ac603_cleanup_returns_history_count() -> None:
    with db() as c, c.transaction(force_rollback=True):
        r = start(c)
        c.execute(
            "update request_keys set expires_at='2024-01-01' where run_id=%s",
            (r,),
        )
        assert c.execute("select cleanup('2024-01-01',1)").fetchone() == (0,)
        assert not c.execute(
            "select 1 from request_keys where run_id=%s",
            (r,),
        ).fetchone()
        c.execute(
            "update runs set status='SUCCEEDED',closed_at='2024-01-01' where run_id=%s",
            (r,),
        )
        assert c.execute("select cleanup('2024-01-08',1)").fetchone() == (1,)
        permanent, expired = start(c), start(c)
        c.execute(
            "update request_keys set expires_at='2024-01-01' where run_id=%s",
            (expired,),
        )
        c.execute("select cleanup('infinity',500)")
        assert c.execute(
            "select run_id::text from request_keys where run_id in (%s,%s)",
            (permanent, expired),
        ).fetchall() == [(permanent,)]


def test_ac603_retention() -> None:
    with db() as c:
        parent, child, expired, failed, review = [start(c) for _ in range(5)]
        c.execute(
            "insert into children(parent,child,path) values(%s,%s,'s1')",
            (parent, child),
        )
        c.execute(
            "update runs set status='SUCCEEDED',closed_at='2025-01-01' where "
            "run_id in (%s,%s)",
            (child, expired),
        )
        c.execute(
            "update runs set status='FAILED',closed_at='2025-01-01' where run_id=%s",
            (failed,),
        )
        c.execute("update runs set status='NEEDS_REVIEW' where run_id=%s", (review,))

        def clean(t: str) -> object:
            with db() as other:
                return other.execute("select cleanup(%s,1)", (t,)).fetchone()

        def exists(r: str) -> int:
            return c.execute(
                "select count(*) from history where run_id=%s",
                (r,),
            ).fetchone()[0]

        clean("2025-01-07 23:59:59Z")
        assert exists(expired)
        with ThreadPoolExecutor(2) as pool:
            jobs = [pool.submit(clean, "2025-01-08") for _ in range(2)]
            old = c.execute(
                "select request from request_keys where run_id=%s",
                (expired,),
            ).fetchone()[0]
            assert c.execute(
                "select apply('start',%s)",
                (psycopg.types.json.Jsonb(old | {"run": str(uuid4())}),),
            ).fetchone() == (expired,)
            for j in jobs:
                j.result()
        assert not exists(expired)
        assert exists(child)
        assert exists(review)
        assert exists(failed)
        clean("2025-01-31")
        assert not exists(failed)
        assert exists(child)


def test_ac605_actual_graph() -> None:
    with db() as c:
        run = c.execute(
            "select run_id from runs where workflow='cloud.noisy.v1' and "
            "status='SUCCEEDED' limit 1",
        ).fetchone()[0]
        rows = dict(
            c.execute(
                "select step_id,intervals from execution_graph where run_id=%s",
                (run,),
            ).fetchall(),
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


def test_ac603_independent_log_expiry() -> None:
    with db() as c, c.transaction(force_rollback=True):
        aid = uuid4()
        r = start(c)
        c.execute(
            """
                insert into attempts(attempt_id,run_id,step_id,lease_until,
                    attempt_deadline,token,state,ended_at)
                values(%s,%s,'',now(),now(),'{}','DONE','2025-01-01')
                """,
            (aid, r),
        )
        c.execute("insert into log_buffers values(%s,now(),false,'[]',null)", (aid,))
        c.execute("select cleanup('2025-01-03T23:59:59Z',50)")
        assert c.execute(
            "select 1 from log_buffers where attempt_id=%s",
            (aid,),
        ).fetchone()
        c.execute("select cleanup('2025-01-04T00:00:00Z',50)")
        assert not c.execute(
            "select 1 from log_buffers where attempt_id=%s",
            (aid,),
        ).fetchone()
        assert c.execute("select 1 from history where run_id=%s", (r,)).fetchone()


@pytest.mark.parametrize(("outcome", "days"), [("CANCELLED", 7), ("TIMED_OUT", 30)])
def test_ac603_deadlines(outcome: str, days: int) -> None:
    with db() as c, c.transaction(force_rollback=True):
        r = start(c)
        c.execute(
            "update runs set status=%s,closed_at='2025-01-01' where run_id=%s",
            (outcome, r),
        )
        for delta, expected in [("-1 microsecond", True), ("0 seconds", False)]:
            c.execute(
                "select cleanup('2025-01-01'::timestamptz+%s*interval '1 "
                "day'+%s::interval,50)",
                (days, delta),
            )
            assert (
                bool(
                    c.execute("select 1 from history where run_id=%s", (r,)).fetchone(),
                )
                == expected
            )
