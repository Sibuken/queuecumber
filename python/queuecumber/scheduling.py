# SPDX-FileCopyrightText: Queuecumber contributors

"""Portable selectors and immutable schedule definitions for the PostgreSQL profile."""

import dis
import json
from typing import TYPE_CHECKING, Any, TypedDict
from zoneinfo import ZoneInfo, ZoneInfoNotFoundError

from .codec import encode, typed

if TYPE_CHECKING:
    from collections.abc import Callable
    from datetime import datetime

    from .workflow import Handler


class ScheduleOptions(TypedDict, total=False):
    """Describe the optional timing and overlap policies of a scheduled start."""

    cron: str | None
    interval: float | None
    at: datetime | None
    zone: str
    start: datetime | None
    misfire: str
    catch_up: int
    overlap: str


MIN_SELECTOR_INSTRUCTIONS = 2
MAX_CATCH_UP = 100
CRON_FIELDS = 5


def selector(fn: Callable) -> list[str]:
    """Compile a direct input field path without running user code in the scheduler."""
    ops = [
        i
        for i in dis.get_instructions(fn)
        if i.opname not in ("RESUME", "CACHE", "NOP")
    ]
    if (
        len(ops) < MIN_SELECTOR_INSTRUCTIONS
        or ops[0].opname not in {"LOAD_FAST", "LOAD_FAST_BORROW"}
        or ops[0].arg != 0
        or ops[-1].opname != "RETURN_VALUE"
    ):
        msg = "use a field path"
        raise ValueError(msg)
    path = []
    for op in ops[1:-1]:
        if op.opname != "LOAD_ATTR" or op.argval.startswith("_"):
            msg = "use a field path"
            raise ValueError(msg)
        path.append(op.argval)
    return path


def route(
    queue: str,
    version: str,
    priority: str,
    fairness_key: Callable | None,
) -> dict[str, Any]:
    """Validate routing options and omit default fields."""
    if (
        not queue.strip()
        or not version.strip()
        or priority not in ("high", "normal", "low")
    ):
        msg = "invalid route"
        raise ValueError(msg)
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


# Keep the documented keyword options explicit.
def schedule_definition(  # noqa: PLR0913
    name: str,
    handler: Handler,
    value: object,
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
    """Validate a schedule and encode its workflow input."""
    if (
        not name
        or not tenant
        or handler.kind != "workflow"
        or sum(v is not None for v in (cron, interval, at)) != 1
    ):
        msg = "schedule"
        raise ValueError(msg)
    if (
        misfire not in ("SKIP", "COALESCE", "CATCH_UP")
        or overlap not in ("SKIP", "LATEST", "PARALLEL")
        or not 1 <= catch_up <= MAX_CATCH_UP
    ):
        msg = "schedule policy"
        raise ValueError(msg)
    try:
        ZoneInfo(zone)
    except ZoneInfoNotFoundError as e:
        msg = "zone"
        raise ValueError(msg) from e
    if at and start:
        msg = "duplicate start"
        raise ValueError(msg)
    first = at or start
    if first and first.utcoffset() is None:
        msg = "absolute date required"
        raise ValueError(msg)
    if interval is not None and round(interval * 1000) < 1:
        msg = "interval"
        raise ValueError(msg)
    if cron is not None and len(cron.split()) != CRON_FIELDS:
        msg = "cron"
        raise ValueError(msg)
    return {
        "name": name,
        "namespace": namespace,
        "tenant": tenant,
        "workflow": handler.name,
        "registration": handler.registration,
        "input": json.loads(encode(typed(handler.input, value))),
        "zone": zone,
        "cron": cron,
        "interval_ms": None if interval is None else round(interval * 1000),
        "start": first.isoformat() if first else None,
        "misfire": misfire,
        "catch_up": catch_up,
        "overlap": overlap,
    }
