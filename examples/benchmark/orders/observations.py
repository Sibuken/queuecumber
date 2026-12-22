# SPDX-FileCopyrightText: Queuecumber contributors

"""Reconcile terminal workflow records and summarize PostgreSQL counters."""

import itertools
from math import isfinite
from uuid import UUID

from examples.benchmark.orders.stats import percentiles

COUNTERS = (
    "wal",
    "xact_commit",
    "xact_rollback",
    "blks_read",
    "blks_hit",
    "temp_bytes",
    "deadlocks",
    "sessions",
)
GAUGES = ("connections", "active", "waiting")


def _database(rows: list[dict], name: str) -> dict:
    totals = dict.fromkeys(COUNTERS, 0)
    peaks = dict.fromkeys(GAUGES, 0)
    seconds = 0.0
    for row in rows:
        seconds += row["samples"][-1]["time"] - row["samples"][0]["time"]
        samples = [sample["postgres"][name] for sample in row["samples"]]
        for before, after in itertools.pairwise(samples):
            if before["reset"] != after["reset"] or any(
                after[k] < before[k] for k in COUNTERS
            ):
                msg = f"PostgreSQL counters reset in {name}"
                raise ValueError(msg)
        for key in COUNTERS:
            totals[key] += samples[-1][key] - samples[0][key]
        for key in GAUGES:
            peaks[key] = max(peaks[key], *(s[key] for s in samples))
    blocks = totals["blks_hit"] + totals["blks_read"]
    return {
        **totals,
        "peak": peaks,
        "hit_pct": round(100 * totals["blks_hit"] / blocks, 3) if blocks else None,
        "wal_kib_s": round(totals["wal"] / 1024 / seconds, 3),
        "wal_kib_per_workflow": totals["wal"]
        / 1024
        / sum(len(r["runs"]) for r in rows),
        "wal_kib_per_order": totals["wal"] / 1024 / sum(len(r["orders"]) for r in rows),
    }


def observations(rows: list[dict]) -> dict:
    """Combine independent windows without counting idle time between bursts."""
    seconds = 0.0
    peak_open = 0
    max_gap = 0.0
    queue = []
    duration = []
    for row in rows:
        runs = row["runs"]
        expected = {
            "prefect": "COMPLETED",
            "queuecumber": "SUCCEEDED",
            "procrastinate": "succeeded",
        }[row["engine"]]
        parse_id = int if row["engine"] == "procrastinate" else UUID
        requested = {parse_id(req["run_id"]) for req in row["requests"]}
        if (
            not runs
            or len(runs) != len(requested)
            or len(requested) != len(row["requests"])
            or requested != {parse_id(r["run_id"]) for r in runs}
        ):
            msg = "Terminal workflow IDs do not match submissions"
            raise ValueError(msg)
        changes = []
        for run in runs:
            start, active, end = run["submitted"], run["started"], run["finished"]
            if (
                run["state"] != expected
                or not all(t is not None and isfinite(t) for t in (start, active, end))
                or not row["start"] <= start <= active <= end
            ):
                msg = f"Invalid terminal workflow record: {run}"
                raise ValueError(msg)
            queue.append((active - start) * 1000)
            duration.append((end - start) * 1000)
            changes.extend(((start, 1), (end, -1)))
        # Count unfinished workflows, including those waiting on an activity.
        open_runs = 0
        for _, change in sorted(changes):
            open_runs += change
            peak_open = max(peak_open, open_runs)
        seconds += max(r["finished"] for r in runs) - row["start"]
        times = [sample["time"] for sample in row["samples"]]
        for before, after in itertools.pairwise(times):
            max_gap = max(max_gap, after - before)
    return {
        "completed": len(duration),
        "peak_open": peak_open,
        "max_sample_gap_s": round(max_gap, 3),
        "workflows_s": len(duration) / seconds,
        "queue_ms": percentiles(queue),
        "workflow_ms": percentiles(duration),
        "postgres": {key: _database(rows, key) for key in ("orders", "backend")},
    }
