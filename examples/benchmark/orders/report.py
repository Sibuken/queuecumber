# SPDX-FileCopyrightText: Queuecumber contributors

"""Recompute the four comparisons from raw bursts, checking summary consistency."""

import argparse
import json
import sys
from collections import Counter
from pathlib import Path

from examples.benchmark.orders.stats import percentiles, summarize


def aggregate(rows: list[dict]) -> dict:
    """Combine results from repeated trials."""
    results = [summarize(row) for row in rows]
    seconds = sum(r["seconds"] for r in results)
    requests = [item for row in rows for item in row["requests"]]
    orders = [item for row in rows for item in row["orders"]]
    windows = [r["resources"] for r in results]
    cpu_ms = sum(r["resources"]["cpu_ms_per_order"] * r["count"] for r in results)
    components = {}
    for service in windows[0]["components"]:
        components[service] = {
            "cpu_ms_per_order": round(
                sum(
                    r["resources"]["components"][service]["cpu_ms_per_order"]
                    * r["count"]
                    for r in results
                )
                / len(orders),
                3,
            ),
            "peak_mib": round(
                max(w["components"][service]["peak_mib"] for w in windows),
                2,
            ),
        }
    counts = Counter(r["worker_pid"] for r in orders)
    return {
        "orders_by_process": sorted(counts.values(), reverse=True)
        if rows[0]["engine"] == "queuecumber"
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
        "avg_cores": round(cpu_ms / 1000 / sum(w["seconds"] for w in windows), 3),
        "peak_mib": round(max(w["peak_mib"] for w in windows), 2),
        "resource_samples": sum(w["samples"] for w in windows),
        "components": components,
    }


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
            results.append(aggregate(rows))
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
