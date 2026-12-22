# SPDX-FileCopyrightText: Queuecumber contributors

"""Recompute the comparisons from raw bursts, checking summary consistency."""

import argparse
import json
import sys
from collections import Counter
from pathlib import Path

from examples.benchmark.orders.observations import observations
from examples.benchmark.orders.pool_stats import worker_metrics
from examples.benchmark.orders.stats import percentiles, summarize


def aggregate(rows: list[dict], workers: int | None = None) -> dict:
    """Combine results from repeated trials."""
    results = [summarize(row) for row in rows]
    seconds = sum(r["seconds"] for r in results)
    requests = [item for row in rows for item in row["requests"]]
    orders = [item for row in rows for item in row["orders"]]
    windows = [r["resources"] for r in results]
    wall = sum(w["seconds"] for w in windows)
    cpu_ms = sum(r["resources"]["cpu_ms_per_order"] * r["count"] for r in results)
    components = {}
    for service in windows[0]["components"]:
        service_cpu = sum(
            r["resources"]["components"][service]["cpu_ms_per_order"] * r["count"]
            for r in results
        )
        components[service] = {
            "cpu_ms_per_order": round(service_cpu / len(orders), 3),
            "avg_cores": round(service_cpu / 1000 / wall, 4),
            "peak_mib": round(
                max(w["components"][service]["peak_mib"] for w in windows),
                2,
            ),
        }
    counts = Counter(r["worker_pid"] for r in orders)
    result = {
        "orders_by_process": sorted(counts.values(), reverse=True)
        if rows[0]["engine"] != "prefect"
        else [],
        "engine": rows[0]["engine"],
        "batch": rows[0]["batch"],
        "orders": len(orders),
        "requests": len(requests),
        "seconds": round(seconds, 3),
        "orders_s": round(len(orders) / seconds, 3),
        "rounds_orders_s": [round(r["orders_s"], 3) for r in results],
        "http_ms": percentiles([r["http_ms"] for r in requests]),
        "commit_ms": percentiles(
            [(r["finished"] - r["created"]) * 1000 for r in orders],
        ),
        "carrier_ms": percentiles([r["carrier_ms"] for r in orders]),
        "worker_pids": len({r["worker_pid"] for r in orders}),
        "cpu_ms_per_order": round(cpu_ms / len(orders), 3),
        "avg_cores": round(cpu_ms / 1000 / wall, 3),
        "resource_seconds": round(wall, 3),
        "peak_mib": round(max(w["peak_mib"] for w in windows), 2),
        "resource_samples": sum(w["samples"] for w in windows),
        "components": components,
    }
    if "runs" in rows[0]:
        result.update(observations(rows))
    if workers and workers > 1:
        # Different container PID namespaces can assign identical process IDs.
        result.pop("worker_pids")
        result.pop("orders_by_process")
    if workers:
        result.update(worker_metrics(rows, workers))
    return result


def _add_ids(seen: set[str], values: list[str]) -> None:
    if seen.intersection(values) or len(set(values)) != len(values):
        msg = "Duplicate order or run ID"
        raise ValueError(msg)
    seen.update(values)


def compare(folder: Path) -> dict:
    """Compare measurements for the same workload."""
    summary = json.loads((folder / "summary.json").read_text())
    if summary["status"] != "complete":
        msg = "No complete benchmark"
        raise ValueError(msg)
    cfg = summary["config"]
    remaining = summary["results"].copy()
    ids = set()
    runs = set()
    results = []
    only = cfg.get("queuecumber_only") or cfg.get("processes")
    engines = ["queuecumber"] if only else ["queuecumber", "prefect"]
    if cfg.get("prefect_only"):
        engines = ["prefect"]
    elif cfg.get("procrastinate_only"):
        engines = ["procrastinate"]
    for batch in (1, cfg["batch"]):
        for engine in engines:
            rows = []
            for number in range(1, cfg["repeats"] + 1):
                path = folder / f"round-{number}-{batch}-{engine}.json"
                row = json.loads(path.read_text())
                if (row["batch"], row["engine"], row["count"], row["delay_ms"]) != (
                    batch,
                    engine,
                    cfg["count"],
                    cfg["delay_ms"],
                ):
                    msg = f"Wrong scenario in {path}"
                    raise ValueError(msg)
                remaining.remove(summarize(row))
                _add_ids(ids, [item["id"] for item in row["orders"]])
                _add_ids(runs, [item["run_id"] for item in row["requests"]])
                rows.append(row)
            result = aggregate(rows, cfg.get("workers"))
            if "targets" in cfg:
                result["rounds"] = [
                    aggregate([row], cfg.get("workers")) for row in rows
                ]
            results.append(result)
    if (
        remaining
        or len(list(folder.glob("round-*.json"))) != len(engines) * 2 * cfg["repeats"]
    ):
        msg = "Unexpected rounds"
        raise ValueError(msg)
    return {
        "run": folder.name,
        "config": cfg,
        "orders": len(ids),
        "runs": len(runs),
        "results": results,
    }


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("folder", type=Path)
    json.dump(compare(parser.parse_args().folder), sys.stdout, indent=2)
    sys.stdout.write("\n")
