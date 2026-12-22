# SPDX-FileCopyrightText: Queuecumber contributors

"""Apply fixed budgets to individual bursts and regression limits to pooled results."""

import argparse
import json
import sys
from pathlib import Path

from examples.benchmark.orders.report import compare

ASYNC_SLOTS = 2


def metrics(row: dict) -> dict[str, float]:
    """Project a verified Queuecumber result onto the load test targets."""
    pg = row["postgres"]
    return {
        "orders_s": row["orders_s"],
        "workflows_s": row["workflows_s"],
        "commit_p95_ms": row["commit_ms"]["p95"],
        "http_p95_ms": row["http_ms"]["p95"],
        "cpu_ms_per_order": row["cpu_ms_per_order"],
        "avg_cores": row["avg_cores"],
        "peak_mib": row["peak_mib"],
        "journal_cpu_ms_per_order": row["components"]["journal"]["cpu_ms_per_order"],
        "journal_wal_kib_per_workflow": pg["backend"]["wal_kib_per_workflow"],
        "orders_wal_kib_per_order": pg["orders"]["wal_kib_per_order"],
        "connections_per_db": max(db["peak"]["connections"] for db in pg.values()),
        "lock_waiters_per_db": max(db["peak"]["waiting"] for db in pg.values()),
        "deadlocks": sum(db["deadlocks"] for db in pg.values()),
        "temp_bytes": sum(db["temp_bytes"] for db in pg.values()),
    }


def evaluate(candidate: dict, release: dict, targets: dict) -> list[dict]:
    """Check the worst round for each absolute limit and compare pooled ratios."""
    position = 0 if candidate["batch"] == 1 else 1
    rounds = [metrics(r) for r in candidate["rounds"]]
    checks = []
    for direction in ("minimum", "maximum"):
        lower = direction == "minimum"
        for name, limits in targets[direction].items():
            values = [r[name] for r in rounds]
            observed = min(values) if lower else max(values)
            limit = limits[position]
            checks.append(
                {
                    "metric": name,
                    "round": values.index(observed) + 1,
                    "observed": observed,
                    direction: limit,
                    "passed": observed >= limit if lower else observed <= limit,
                },
            )
    new, old = metrics(candidate), metrics(release)
    for rule, limit in targets["relative_to_release"].items():
        direction, name = rule.removesuffix("_ratio").split("_", 1)
        ratio = new[name] / old[name]
        checks.append(
            {
                "metric": name + "_ratio",
                "observed": ratio,
                "minimum" if direction == "min" else "maximum": limit,
                "passed": ratio >= limit if direction == "min" else ratio <= limit,
            },
        )
    return checks


def review(candidate: dict, release: dict, prefect: dict) -> dict:
    """Reject mismatched workloads and compare each batch size independently."""
    targets = json.loads(Path(__file__).with_name("targets.json").read_text())
    current = candidate["config"]
    for report in (candidate, release, prefect):
        config = report["config"]
        if (
            config["targets"] != targets
            or any(config.get(k) != v for k, v in targets["profile"].items())
            or any(config[k] != current[k] for k in ("docker", "postgres", "versions"))
            or len(report["results"]) != len(targets["minimum"]["orders_s"])
        ):
            msg = "Incompatible benchmark profile, host, dependencies or targets"
            raise ValueError(msg)
    if (
        not current["revision"]
        or not release["config"]["revision"]
        or current["revision"] == release["config"]["revision"]
        or current["revision"] != prefect["config"]["revision"]
        or current["slots"] != release["config"]["slots"]
        or current["slots"]["async_io"] != ASYNC_SLOTS
        or current["processes"]
        or release["config"]["processes"]
    ):
        msg = "Expected two distinct revisions with the standard two async slots"
        raise ValueError(msg)
    cases = []
    for new, old, other in zip(
        candidate["results"],
        release["results"],
        prefect["results"],
        strict=True,
    ):
        if (
            not new["batch"] == old["batch"] == other["batch"]
            or new["engine"] != "queuecumber"
            or old["engine"] != "queuecumber"
            or other["engine"] != "prefect"
        ):
            msg = "Wrong comparison cases"
            raise ValueError(msg)
        cases.append(
            {
                "batch": new["batch"],
                "vs_prefect": new["orders_s"] / other["orders_s"],
                "checks": evaluate(new, old, targets),
            },
        )
    return {
        "passed": all(check["passed"] for case in cases for check in case["checks"]),
        "cases": cases,
        "candidate": candidate,
        "release": release,
        "prefect": prefect,
    }


def main() -> None:
    """Write all measurements and violations before returning the check status."""
    parser = argparse.ArgumentParser(description=__doc__)
    for name in ("candidate", "release", "prefect"):
        parser.add_argument(name, type=Path)
    args = parser.parse_args()
    result = review(
        compare(args.candidate),
        compare(args.release),
        compare(args.prefect),
    )
    json.dump(result, sys.stdout, allow_nan=False, indent=2)
    sys.stdout.write("\n")
    if not result["passed"]:
        raise SystemExit(1)


if __name__ == "__main__":
    main()
