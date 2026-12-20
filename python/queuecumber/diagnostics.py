"""Per-executor, bounded best-effort copies. The commit path never waits for I/O."""

import json
import re
import time
from collections import OrderedDict, deque
from contextlib import contextmanager
from contextvars import ContextVar
from datetime import UTC, datetime
from http.client import HTTPConnection, HTTPSConnection
from queue import Full, Queue
from threading import Lock, Thread
from typing import Any
from urllib.parse import urlsplit
from uuid import uuid4

import psycopg
from psycopg.types.json import Jsonb

from .settings import ListenerSettings, telemetry_settings

_current: ContextVar[dict | None] = ContextVar("diagnostics", default=None)
_lock = Lock()
_batches: OrderedDict[str, dict[str, Any]] = OrderedDict()
_output: Queue[dict] = Queue(2048)
_spans: Queue[dict] = Queue(64)
_sensitive = re.compile(
    r"(?i)(password|secret|token|api[-_]?key|private[-_]?key|\bkey\b|authorization|cookie|bearer|credential)|://[^/\s]+@"
)


def attempt_number() -> int:
    return (_current.get() or {}).get("number", 0)


def offer(q: Queue, item: dict) -> bool:
    try:
        q.put_nowait(item)
    except Full:
        return False
    return True


def log(message: str, level: str = "INFO") -> None:
    ctx = _current.get()
    if not ctx:
        return
    aid = ctx["attempt_id"]
    match = _sensitive.search(message)
    row = dict(
        entry_id=uuid4().hex,
        timestamp=datetime.now(UTC).isoformat(),
        level=level if level in ("INFO", "ERROR", "WARN", "DEBUG") else "INFO",
        message=message[: match.start()][:2048] + "[redacted]"
        if match
        else message[:2048],
    )
    ok = offer(_output, ctx | row)
    size = len(json.dumps(row).encode()) + 2
    with _lock:
        item = _batches.setdefault(
            aid, dict(rows=deque(), size=0, gap=False, dirty=False)
        )
        item["rows"].append((row, size))
        item["size"] += size
        item["gap"] |= not ok
        item["dirty"] = True
        while len(item["rows"]) > 500 or item["size"] > 262144:
            item["size"] -= item["rows"].popleft()[1]
            item["gap"] = True
        if len(_batches) > 32:
            _batches.popitem(last=False)


def buffer(aid: str):
    with _lock:
        item = _batches[aid]
        return [r for r, _ in item["rows"]], item["gap"]


@contextmanager
def context(
    run: str, attempt: str, handler: str, step: str, number: int = 1, previous: str = ""
):
    start = time.time_ns()
    trace = attempt.replace("-", "")
    ctx = dict(
        run_id=run,
        attempt_id=attempt,
        handler=handler,
        step_id=step,
        number=number,
        trace_id=trace,
    )
    token = _current.set(ctx)
    try:
        yield
    finally:
        _current.reset(token)
        if telemetry_settings().endpoint:
            offer(
                _spans,
                dict(
                    traceId=trace,
                    spanId=trace[-16:],
                    name="activity" if step else "activation",
                    startTimeUnixNano=str(start),
                    endTimeUnixNano=str(time.time_ns()),
                    kind=1,
                    links=[dict(traceId=previous, spanId=previous[-16:])]
                    if previous
                    else [],
                    attributes=[
                        dict(key=k, value=dict(stringValue=str(v)))
                        for k, v in ctx.items()
                    ],
                ),
            )


def stdout():
    while True:
        try:
            print(json.dumps(_output.get()), flush=True)
        except OSError:
            pass


def export():
    dest = urlsplit(telemetry_settings().endpoint)
    if not dest.hostname or (
        dest.scheme != "https"
        and not (dest.scheme == "http" and dest.hostname == "127.0.0.1")
    ):
        return
    while True:
        span = _spans.get()
        client = (HTTPSConnection if dest.scheme == "https" else HTTPConnection)(
            dest.hostname, dest.port, timeout=1
        )
        try:
            body = dict(
                resourceSpans=[
                    dict(
                        scopeSpans=[dict(scope=dict(name="queuecumber"), spans=[span])]
                    )
                ]
            )
            client.request(
                "POST",
                dest.path,
                json.dumps(body),
                {"Content-Type": "application/json"},
            )
            client.getresponse().close()
        except Exception:
            pass
        finally:
            client.close()


def persist():
    db = None
    while True:
        time.sleep(0.15)
        with _lock:
            pending = [
                (aid, [v for v, _ in item["rows"]], item["gap"])
                for aid, item in _batches.items()
                if item["dirty"]
            ]
            for aid, _, _ in pending:
                _batches[aid]["dirty"] = False
        if not pending:
            continue
        try:
            if db is None or db.closed:
                db = psycopg.connect(
                    ListenerSettings().listen_dsn.get_secret_value(),
                    application_name="qc-logs",
                    connect_timeout=2,
                    autocommit=True,
                    options="-c statement_timeout=500",
                )
            for aid, rows, gap in pending:
                db.execute(
                    """insert into queuecumber.log_buffers(attempt_id,last_batch_at,incomplete,entries)
                select attempt_id,clock_timestamp(),%s,%s from queuecumber.attempts cross join queuecumber.retention
                where attempt_id=%s and (ended_at is null or ended_at>now()-logs)
                on conflict(attempt_id) do update set entries=excluded.entries,last_batch_at=excluded.last_batch_at,incomplete=excluded.incomplete""",
                    (gap, Jsonb(rows), aid),
                )
        except psycopg.Error:
            with _lock:
                for aid, _, _ in pending:
                    if aid in _batches:
                        _batches[aid].update(gap=True, dirty=True)


def start():
    for fn in (stdout, persist):
        Thread(target=fn, daemon=True).start()
    if telemetry_settings().endpoint:
        Thread(target=export, daemon=True).start()
