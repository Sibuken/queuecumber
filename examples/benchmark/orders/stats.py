# SPDX-FileCopyrightText: Queuecumber contributors

"""Reconcile raw order data and aggregate synchronized cgroup samples."""

from itertools import pairwise
from math import ceil, isfinite

SHARED = ("intake", "orders", "carrier")
BACKENDS = {
    "procrastinate": ("queued", "journal"),
    "queuecumber": ("worker", "journal"),
    "prefect": ("process", "prefect-server", "prefect-db"),
}


def totals(samples: list[dict], count: int, engine: str | None = None) -> dict:
    """Calculate resource totals across processes."""
    first, last = samples[0], samples[-1]
    if engine and first["stats"].keys() != set(SHARED + BACKENDS[engine]):
        msg = "Resource samples do not cover the expected containers"
        raise ValueError(msg)
    wall = last["time"] - first["time"]
    if not first["stats"] or not isfinite(wall) or wall <= 0:
        msg = "Invalid resource sampling window"
        raise ValueError(msg)
    for before, after in pairwise(samples):
        if (
            not before["time"] < after["time"]
            or before["stats"].keys() != after["stats"].keys()
            or any(
                after["stats"][service]["cpu_ns"] < stats["cpu_ns"]
                for service, stats in before["stats"].items()
            )
        ):
            msg = "Out-of-order samples, missing service or restarted container"
            raise ValueError(msg)
    components = {}
    for name in first["stats"]:
        cpu = last["stats"][name]["cpu_ns"] - first["stats"][name]["cpu_ns"]
        components[name] = {
            "cpu_ms_per_order": cpu / 1e6 / count,
            "peak_mib": max(r["stats"][name]["memory"] for r in samples) / 2**20,
        }
    cpu = sum(c["cpu_ms_per_order"] for c in components.values())
    return {
        "seconds": wall,
        "samples": len(samples),
        "cpu_ms_per_order": cpu,
        "avg_cores": cpu * count / 1000 / wall,
        "peak_mib": max(sum(v["memory"] for v in r["stats"].values()) for r in samples)
        / 2**20,
        "components": components,
    }


def percentiles(values: list[float]) -> dict:
    """Summarize the observed latency distribution."""
    ordered = sorted(values)
    return {
        f"p{p}": round(ordered[ceil(len(values) * p / 100) - 1], 2)
        for p in (50, 95, 99)
    }


def summarize(data: dict) -> dict:
    """Build a report from measured results."""
    orders, requests = data["orders"], data["requests"]
    submitted = {
        item["id"]: item["units"] for req in requests for item in req["orders"]
    }
    count = data["count"]
    if (
        len(submitted) != count
        or any(len(req["orders"]) != data["batch"] for req in requests)
        or len(orders) != count
        or len(requests) * data["batch"] != count
        or len({req["run_id"] for req in requests}) != len(requests)
        or {row["id"] for row in orders} != set(submitted)
    ):
        msg = "Missing or duplicate orders or runs"
        raise ValueError(msg)
    by_id = {row["id"]: row for row in orders}
    for row in orders:
        if (
            row["status"] != "quoted"
            or row["calls"] != 1
            or row["units"] != submitted[row["id"]]
            or row["cents"] != 400 + 25 * row["units"]
            or row["finished"] <= row["created"]
            or row["carrier_ms"] < data["delay_ms"]
        ):
            msg = f"Incorrect carrier result: {row}"
            raise ValueError(msg)
    for req in requests:
        pids = {by_id[item["id"]]["worker_pid"] for item in req["orders"]}
        if data["engine"] == "prefect" and (len(pids) != 1 or 1 in pids):
            msg = "Expected one flow subprocess per deployment run"
            raise ValueError(msg)
    elapsed = max(r["finished"] for r in orders) - data["start"]
    return {
        "engine": data["engine"],
        "batch": data["batch"],
        "count": count,
        "requests": len(requests),
        "seconds": elapsed,
        "orders_s": count / elapsed,
        "http_ms": percentiles([r["http_ms"] for r in requests]),
        "commit_ms": percentiles(
            [(r["finished"] - r["created"]) * 1000 for r in orders],
        ),
        "carrier_ms": percentiles([r["carrier_ms"] for r in orders]),
        "worker_pids": len({r["worker_pid"] for r in orders}),
        "resources": totals(
            data["samples"],
            count,
            data["engine"] if "runs" in data else None,
        ),
    }
