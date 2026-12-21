# SPDX-FileCopyrightText: Queuecumber contributors

"""Nearest-rank latency percentiles in milliseconds."""

from math import ceil

_P99_FULL_SAMPLE = 100


def summarize(rows: list[dict], elapsed: float) -> dict:
    """Build a report from measured results."""
    if not rows or elapsed <= 0:
        msg = "A completed request and a positive duration are required"
        raise ValueError(msg)
    result: dict = {
        "completed": len(rows),
        "throughput": round(len(rows) / elapsed, 3),
        "p99_is_max": len(rows) < _P99_FULL_SAMPLE,
    }
    for metric in ("start_ms", "work_ms", "finish_ms", "http_ms"):
        values = sorted(row[metric] for row in rows)
        result[metric] = {
            f"p{p}": round(values[ceil(p * len(values) / 100) - 1], 3)
            for p in (50, 95, 99)
        }
    return result
