# SPDX-FileCopyrightText: Queuecumber contributors

"""Per-executor, bounded best-effort copies. The commit path never waits for I/O."""

import json
import os
import re
import socket
import time
from contextlib import contextmanager, suppress
from contextvars import ContextVar
from datetime import UTC, datetime
from queue import Empty, Full, Queue
from threading import Thread
from typing import TYPE_CHECKING

if TYPE_CHECKING:
    from collections.abc import Generator

_current: ContextVar[dict | None] = ContextVar("diagnostics", default=None)
_events: Queue[dict] = Queue(2048)
_gaps: Queue[str] = Queue(32)
_sensitive = re.compile(
    r"(?i)(password|secret|token|api[-_]?key|private[-_]?key|\bkey\b|authorization|cookie|bearer|credential)|://[^/\s]+@",
)


def attempt_number() -> int:
    """Return the active attempt number or zero outside an attempt."""
    return (_current.get() or {}).get("number", 0)


def _emit(event: dict) -> None:
    try:
        _events.put_nowait(event)
    except Full:
        with suppress(Full):
            _gaps.put_nowait(event["attempt_id"])


def log(message: str, level: str = "INFO") -> None:
    """Redact and enqueue a bounded log entry for the current attempt."""
    ctx = _current.get()
    if not ctx:
        return
    match = _sensitive.search(message)
    row = {
        "timestamp": datetime.now(UTC).isoformat(),
        "level": level if level in ("INFO", "ERROR", "WARN", "DEBUG") else "INFO",
        "message": message[: match.start()][:2048] + "[redacted]"
        if match
        else message[:2048],
    }
    _emit(ctx | row)


@contextmanager
def context(  # noqa: PLR0913, PLR0917 - Preserve the tracing call signature.
    run: str,
    attempt: str,
    handler: str,
    step: str,
    number: int = 1,
    previous: str = "",
) -> Generator[None]:
    """Bind attempt metadata and enqueue a span when the handler exits."""
    start = time.time_ns()
    trace = attempt.replace("-", "")
    ctx = {
        "run_id": run,
        "attempt_id": attempt,
        "handler": handler,
        "step_id": step,
        "number": number,
        "trace_id": trace,
    }
    token = _current.set(ctx)
    try:
        yield
    finally:
        _current.reset(token)
        _emit(ctx | {"start_ns": start, "end_ns": time.time_ns(), "previous": previous})


def _send(channel: socket.socket, payload: dict) -> None:
    data = json.dumps(payload, separators=(",", ":")).encode()
    channel.sendall(len(data).to_bytes(4) + data)


def _forward(channel: socket.socket) -> None:
    with channel, suppress(OSError):
        while True:
            _send(channel, _events.get())
            with suppress(Empty):
                while True:
                    _send(channel, {"gap": _gaps.get_nowait()})


def start() -> None:
    """Transfer the inherited descriptor to one background sender."""
    inherited = os.environ.pop("QUEUECUMBER_TELEMETRY_FD", None)
    if inherited is not None:
        channel = socket.socket(fileno=int(inherited))
        channel.set_inheritable(False)
        Thread(target=_forward, args=(channel,), daemon=True).start()
