# SPDX-FileCopyrightText: Queuecumber contributors

"""AC-706. Merge Prometheus deltas across workers and disjoint load windows."""

import re
from collections import Counter, defaultdict
from itertools import pairwise
from math import ceil, isfinite

POOLS = ("scheduler", "tasks", "renewals", "logs")
COUNTERS = ("created_total", "reused_total", "discarded_total")
GAUGES = ("active", "idle", "capacity")
SAMPLE = re.compile(
    r'queuecumber_postgres_(\w+)\{(?:pool|operation)="(\w+)"'
    r'(?:,le="([^"]+)")?\} (\S+)',
)


def distribution(buckets: dict[str, int], count: int, seconds: float) -> dict:
    """Return conservative upper bounds in microseconds, null for overflow."""
    ordered = sorted(buckets.items(), key=lambda item: float(item[0]))
    if (
        buckets.get("+Inf") != count
        or any(n < 0 for n in buckets.values())
        or any(a[1] > b[1] for a, b in pairwise(ordered))
        or not isfinite(seconds)
        or seconds < 0
    ):
        msg = "Invalid cumulative histogram"
        raise ValueError(msg)
    result = {
        "count": count,
        "mean_us": round(seconds * 1e6 / count, 3) if count else None,
    }
    for percentile in (50, 95, 99):
        rank = ceil(count * percentile / 100)
        bound = next((le for le, n in ordered if rank and n >= rank), "+Inf")
        result[f"p{percentile}_us"] = (
            None if bound == "+Inf" else round(float(bound) * 1e6)
        )
    return result


def _parse(lines: list[str]) -> dict:
    values = {}
    for line in lines:
        match = SAMPLE.fullmatch(line)
        if not match:
            msg = "Invalid PostgreSQL worker metric"
            raise ValueError(msg)
        metric, name, bound, value = match.groups()
        key = (metric, name, bound)
        if key in values or not isfinite(float(value)) or float(value) < 0:
            msg = "Duplicate or invalid worker metric"
            raise ValueError(msg)
        values[key] = float(value) if metric.endswith("_sum") else int(value)
    return values


def _histogram(values: dict, prefix: str, name: str) -> dict:
    buckets = {
        bound: value
        for (key, label, bound), value in values.items()
        if key == prefix + "_bucket" and label == name
    }
    return distribution(
        buckets,
        values[prefix + "_count", name, None],
        values[prefix + "_sum", name, None],
    )


def _delta(first: dict, last: dict) -> dict:
    if first.keys() != last.keys():
        msg = "Missing worker metrics"
        raise ValueError(msg)
    delta = {
        key: last[key] - value
        for key, value in first.items()
        if key[0].removeprefix("pool_") not in GAUGES
    }
    if any(v < 0 for v in delta.values()):
        msg = "Worker counter reset"
        raise ValueError(msg)
    for pool in POOLS:
        if any(("pool_" + key, pool, None) not in delta for key in COUNTERS):
            msg = "Missing worker pool counters"
            raise ValueError(msg)
    for metric, name, _ in delta:
        if metric.endswith("_count"):
            _histogram(delta, metric.removesuffix("_count"), name)
    return delta


def worker_metrics(rows: list[dict], workers: int) -> dict:
    """Subtract per-worker baselines before combining bins and counting sessions."""
    peaks = defaultdict(int)
    totals = Counter()
    finishes = [0] * workers
    for row in rows:
        samples = row["samples"]
        if any(len(s["workers"]) != workers for s in samples):
            msg = "Incomplete worker coverage"
            raise ValueError(msg)
        snapshots = [[_parse(lines) for lines in s["workers"]] for s in samples]
        for group in snapshots:
            for name in POOLS:
                for gauge in GAUGES:
                    value = sum(m["pool_" + gauge, name, None] for m in group)
                    peaks[name, gauge] = max(peaks[name, gauge], value)
        for i, first in enumerate(snapshots[0]):
            changes = _delta(first, snapshots[-1][i])
            finishes[i] += changes["sql_seconds_count", "finish", None]
            totals.update(changes)
    pools = {
        name: {
            **{key: totals["pool_" + key, name, None] for key in COUNTERS},
            **{"peak_" + key: peaks[name, key] for key in GAUGES},
            "wait": _histogram(totals, "pool_wait_seconds", name),
        }
        for name in POOLS
    }
    sql = {
        name: _histogram(totals, "sql_seconds", name)
        for metric, name, _ in totals
        if metric == "sql_seconds_count"
    }
    if not all(sql.get(op, {}).get("count") for op in ("finish", "claim_batch")):
        msg = "Missing worker SQL timings"
        raise ValueError(msg)
    return {"pools": pools, "sql": sql, "finish_calls_by_worker": finishes}
