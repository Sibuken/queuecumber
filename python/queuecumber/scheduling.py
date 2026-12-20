"""Portable selectors and immutable schedule definitions for the PostgreSQL profile."""

import dis
from collections.abc import Callable
from datetime import datetime
from typing import Any
from zoneinfo import ZoneInfo, ZoneInfoNotFoundError

from .codec import encode, typed


def selector(fn: Callable) -> list[str]:
    """Compile a direct input field path without running user code in the scheduler."""
    ops = [
        i
        for i in dis.get_instructions(fn)
        if i.opname not in ("RESUME", "CACHE", "NOP")
    ]
    if (
        len(ops) < 2
        or ops[0].opname not in {"LOAD_FAST", "LOAD_FAST_BORROW"}
        or ops[0].arg != 0
        or ops[-1].opname != "RETURN_VALUE"
    ):
        raise ValueError("use a field path")
    path = []
    for op in ops[1:-1]:
        if op.opname != "LOAD_ATTR" or op.argval.startswith("_"):
            raise ValueError("use a field path")
        path.append(op.argval)
    return path


def route(
    queue: str, version: str, priority: str, fairness_key: Callable | None
) -> dict[str, Any]:
    if (
        not queue.strip()
        or not version.strip()
        or priority not in ("high", "normal", "low")
    ):
        raise ValueError("invalid route")
    result: dict[str, Any] = {}
    if queue != "default":
        result["queue"] = queue
    if version != "1":
        result["version"] = version
    if priority != "normal":
        result["priority"] = priority
    if fairness_key:
        result["fairness_key"] = selector(fairness_key)
    return result


def schedule_definition(
    name: str,
    handler: Any,
    value: Any,
    *,
    tenant: str,
    namespace: str = "cloud",
    cron: str | None = None,
    interval: float | None = None,
    at: datetime | None = None,
    zone: str = "UTC",
    start: datetime | None = None,
    misfire: str = "COALESCE",
    catch_up: int = 1,
    overlap: str = "LATEST",
) -> dict[str, Any]:

    import json

    if (
        not name
        or not tenant
        or handler.kind != "workflow"
        or sum(v is not None for v in (cron, interval, at)) != 1
    ):
        raise ValueError("schedule")
    if (
        misfire not in ("SKIP", "COALESCE", "CATCH_UP")
        or overlap not in ("SKIP", "LATEST", "PARALLEL")
        or not 1 <= catch_up <= 100
    ):
        raise ValueError("schedule policy")
    try:
        ZoneInfo(zone)
    except ZoneInfoNotFoundError as e:
        raise ValueError("zone") from e
    if at and start:
        raise ValueError("duplicate start")
    first = at or start
    if first and first.utcoffset() is None:
        raise ValueError("absolute date required")
    if interval is not None and round(interval * 1000) < 1:
        raise ValueError("interval")
    if cron is not None and len(cron.split()) != 5:
        raise ValueError("cron")
    return dict(
        name=name,
        namespace=namespace,
        tenant=tenant,
        workflow=handler.name,
        registration=handler.registration,
        input=json.loads(encode(typed(handler.input, value))),
        zone=zone,
        cron=cron,
        interval_ms=None if interval is None else round(interval * 1000),
        start=first.isoformat() if first else None,
        misfire=misfire,
        catch_up=catch_up,
        overlap=overlap,
    )
