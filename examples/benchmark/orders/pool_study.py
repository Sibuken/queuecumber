# SPDX-FileCopyrightText: Queuecumber contributors

"""AC-706. Verify the matched order pool control and both worker scaling series."""

import argparse
import json
import sys
from pathlib import Path

from examples.benchmark.orders.report import compare

TARGETS = json.loads(Path(__file__).with_name("pool-targets.json").read_text())
SIZE = TARGETS["connections_per_executor"]
ENVIRONMENT = ("docker", "postgres", "versions", "worker", "worker_python", "revision")
LAYOUTS = (
    (1, 2, 0),
    (1, 2, SIZE),
    (1, 4, SIZE),
    (1, 8, SIZE),
    (2, 1, SIZE),
    (4, 1, SIZE),
    (8, 1, SIZE),
    (1, 1, SIZE),
)


def round_limits(row: dict) -> dict:
    """Check latency and safety budgets on individual bursts."""
    wait = row["pools"]["tasks"]["wait"]["p99_us"]
    return {
        "task_wait_p99_us": wait,
        "discarded": sum(p["discarded_total"] for p in row["pools"].values()),
        "deadlocks": sum(p["deadlocks"] for p in row["postgres"].values()),
        "temp_bytes": sum(p["temp_bytes"] for p in row["postgres"].values()),
    }


def _index(reports: list[dict]) -> dict:
    index = {}
    for report in reports:
        cfg = report["config"]
        layout = (cfg["workers"], cfg["processes"], cfg["order_pool_size"])
        if (
            layout in index
            or layout not in LAYOUTS
            or cfg["pool_targets"] != TARGETS
            or cfg["slots_per_process"] != 1
            or cfg["slots"]["async_io"] != cfg["processes"]
            or any(cfg[k] != v for k, v in TARGETS["profile"].items())
            or any(cfg[k] != reports[0]["config"][k] for k in ENVIRONMENT)
            or [r["batch"] for r in report["results"]] != [1, cfg["batch"]]
        ):
            msg = f"Incompatible pool study input {layout}"
            raise ValueError(msg)
        index[layout] = report
    if missing := set(LAYOUTS) - index.keys():
        msg = f"Missing pool study inputs {sorted(missing)}"
        raise ValueError(msg)
    return index


def review(reports: list[dict]) -> dict:
    """Check the worst burst and compare equal slot counts with and without reuse."""
    index = _index(reports)
    results = []
    failures = []
    for layout in LAYOUTS:
        report = index[layout]
        for row in report["results"]:
            observed = [round_limits(r) for r in row["rounds"]]
            for number, measures in enumerate(observed, 1):
                for key, value in measures.items():
                    if value is None or value > TARGETS["max_" + key]:
                        failures.append(
                            [report["run"], row["batch"], number, key, value],
                        )
            results.append(
                {
                    "run": report["run"],
                    "workers": layout[0],
                    "processes": layout[1],
                    "order_pool_size": layout[2],
                    "limits_by_round": observed,
                    **{k: v for k, v in row.items() if k != "rounds"},
                },
            )
    ratios = []
    for old, new in zip(
        index[1, 2, 0]["results"],
        index[1, 2, SIZE]["results"],
        strict=True,
    ):
        sessions = (
            new["postgres"]["orders"]["sessions"]
            / old["postgres"]["orders"]["sessions"]
        )
        rate = new["orders_s"] / old["orders_s"]
        if sessions > TARGETS["max_order_sessions_ratio"]:
            failures.append(["order_sessions_ratio", new["batch"], sessions])
        if rate < TARGETS["min_orders_s_ratio"]:
            failures.append(["orders_s_ratio", new["batch"], rate])
        ratios.append(
            {
                "batch": new["batch"],
                "order_sessions_ratio": sessions,
                "orders_s_ratio": rate,
            },
        )
    cfg = reports[0]["config"]
    return {
        "passed": not failures,
        "failures": failures,
        "targets": TARGETS,
        "environment": {k: cfg[k] for k in ENVIRONMENT},
        "ratios": ratios,
        "results": results,
    }


def main() -> None:
    """Rebuild the study from raw report directories in any order."""
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("folders", type=Path, nargs=len(LAYOUTS))
    result = review([compare(p) for p in parser.parse_args().folders])
    json.dump(result, sys.stdout, allow_nan=False, indent=2)
    sys.stdout.write("\n")
    if not result["passed"]:
        raise SystemExit(1)


if __name__ == "__main__":
    main()
