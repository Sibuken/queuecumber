"""Nearest-rank latency percentiles in milliseconds."""

from math import ceil


def summarize(rows: list[dict], elapsed: float) -> dict:
    if not rows or elapsed <= 0:
        raise ValueError("A completed request and a positive duration are required")
    result: dict = {"completed": len(rows), "throughput": round(len(rows) / elapsed, 3)}
    for metric in ("start_ms", "work_ms", "finish_ms", "http_ms"):
        values = sorted(row[metric] for row in rows)
        result[metric] = {
            f"p{p}": round(values[ceil(p * len(values) / 100) - 1], 3)
            for p in (50, 95, 99)
        }
    return result
