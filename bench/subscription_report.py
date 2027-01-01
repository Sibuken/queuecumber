# SPDX-FileCopyrightText: Queuecumber contributors

"""Check and summarize the measured managed subscription acceptance windows."""

from __future__ import annotations

import argparse
import csv
import json
import math
from pathlib import Path
from statistics import median

from bench.subscriptions import (
    MODES,
    SIZES,
    WORKERS,
    WORKFLOW_RATE,
    metrics,
    percentiles,
)

WINDOW = 300
REPEATS = 3
WARMUP = 60
SQL = (
    "discovery",
    "claim",
    "renew",
    "status",
    "reader_control",
    "dispatch",
    "scheduler",
    "other",
    "nested",
)
COUNTERS = (
    "received",
    "ignored",
    "accepted",
    "invalid",
    "rejected",
    "unknown",
    "failed",
    "fenced",
    "reconnects",
)
# Number published, matched and distinct after projecting logical keys.
TRAFFIC = {
    "M": (300000, 3000, 3000),
    "F": (300000, 0, 0),
    "D": (30000, 30000, 27000),
    "P": (30000, 30000, 30000),
}


def require(condition: object, name: str, problem: str) -> None:
    """Fail loudly without printing the contents of a raw input file."""
    if not condition:
        message = f"{name} failed {problem}"
        raise ValueError(message)


def validate(data: dict, mode: str, rep: int) -> None:
    """Smoke data, lost records and mismatched repetitions cannot enter the report."""
    name = f"{mode}-{rep}"
    require(data["mode"] == mode and data["repeat"] == rep, name, "identity")
    require(
        not data["smoke"]
        and data["seconds"] >= WINDOW
        and data["resources"]["warmup_seconds"] == WARMUP,
        name,
        "window",
    )
    require(
        data["workers"] == WORKERS and data["instances"] == SIZES.get(mode, 100),
        name,
        "topology",
    )
    require(
        data["extra"] == data["missing"] == 0 and not data.get("backlog"),
        name,
        "key reconciliation",
    )
    require(
        (data["published"], data["matches"], data["unique"])
        == TRAFFIC.get(mode, (0, 0, 0))
        and data["matches"] - data["duplicates"] == data["unique"],
        name,
        "volume",
    )
    controls = mode in {"B0", "B1", "B2", "M"}
    require(
        data["workflow_count"] == (WINDOW * WORKFLOW_RATE if controls else 0),
        name,
        "completed workflows",
    )
    sql = data["sql"]
    if not data["instances"]:
        require(not set(SQL[:6]).intersection(sql), name, "periodic source SQL")
        require(data["source_sessions"] == 0, name, "unneeded source sessions")
        return
    require(data["connections"] == data["instances"], name, "live channels")
    if mode.startswith("R-"):
        require(
            bool(data["handover_seconds"])
            if mode == "R-owner"
            else data["channel_opens"] > data["instances"],
            name,
            "fault exercise",
        )
        return
    require(
        sql.get("dispatch", {}).get("calls", 0) == data["matches"],
        name,
        "delivery SQL",
    )
    if mode != "P":
        require(
            data["channel_opens"] == data["instances"],
            name,
            "unexpected reconnect",
        )
    rows = data["distribution"]
    owners = max(len(sample) for _, sample in rows)
    # A boundary tick can occur on either side of the statistics reset.
    renew = sql["renew"]
    periods = math.ceil(data["seconds"] / 5)
    require(
        0 < renew["calls"] <= owners * periods
        and 0 < renew["rows"] <= data["instances"] * periods,
        name,
        "renewal batch bound",
    )
    # Older matrices predate the separate control pool budget. For V17 a
    # confirmation need not write a row. Do not reward missed lease checks.
    resources = data["resources"]
    if "control_pool" in resources:
        idle = mode in {"I1", "I2", "I3", "F"}
        slots = resources["control_pool"] + (0 if idle else resources["dispatch_pool"])
        require(data["source_sessions"] <= WORKERS * slots, name, "source sessions")
        confirmations = data["observed_renew_rows"]
        require(
            confirmations >= (math.floor(data["seconds"] / 5) - 1) * data["instances"],
            name,
            "lease confirmations",
        )
        require(
            renew["rows"] <= data["instances"] * math.ceil(data["seconds"] / 14),
            name,
            "lease writes",
        )
    if mode != "P":
        require(
            all(sum(s) == data["instances"] for _, s in rows),
            name,
            "assignment gap",
        )
    if mode == "I3":
        require(
            not sql.get("discovery") and data["pg_sessions"] < data["instances"],
            name,
            "idle discovery",
        )


def resource_deltas(data: dict) -> dict:
    """Use only processes sampled at both ends of a window for CPU."""
    before, after = data["before"], data["after"]
    names = (after.keys() & before.keys()) - {"postgres_cpu_us"}
    row = {
        "workers_sampled": len(names),
        "peak_bytes": sum(after[name]["peak_bytes"] for name in names),
        "max_worker_peak_bytes": max(after[name]["peak_bytes"] for name in names),
        "memory_bytes": sum(after[name]["memory_bytes"] for name in names),
        "start_bytes": sum(before[name]["memory_bytes"] for name in names),
    }
    for kind in ("rust", "python"):
        last = {
            (name, p["pid"]): p
            for name in names
            for p in after[name]["processes"]
            if p["kind"] == kind
        }
        first = {
            (name, p["pid"]): p
            for name in names
            for p in before[name]["processes"]
            if p["kind"] == kind
        }
        require(first.keys() == last.keys(), kind, "unexpected process replacement")
        row[kind + "_processes"] = len(last)
        row[kind + "_cpu_s"] = round(
            sum(v["cpu"] - first[k]["cpu"] for k, v in last.items()),
            4,
        )
        for key in ("Pss", "Rss", "fds"):
            unit = "" if key == "fds" else "_kib"
            row[kind + "_" + key.lower() + unit] = sum(p[key] for p in last.values())
    return row


def flatten(data: dict) -> dict:
    """Retain latency tails and separate internal statements from parent calls."""
    row = {
        key: data.get(key, 0)
        for key in (
            "mode",
            "repeat",
            "seconds",
            "instances",
            "published",
            "matches",
            "unique",
            "duplicates",
            "extra",
            "missing",
            "workflow_count",
            "workflows_per_second",
            "wal_bytes",
            "pg_sessions",
            "source_sessions",
            "pg_cpu_seconds",
            "connections",
            "backlog",
            "channel_opens",
            "observed_renew_rows",
            "lock_samples",
        )
    }
    row.update(resource_deltas(data))
    row["rate"] = round(data["published"] / data["seconds"], 3)
    row["owner_transfer_s"] = next(iter(data["handover_seconds"]), None)
    row["max_per_owner"] = max(
        (max(s, default=0) for _, s in data["distribution"]),
        default=0,
    )
    row["max_inflight"] = row["instances"] * data["resources"]["ack_prefetch"]
    row["max_inflight_body_bytes"] = 1024**2 * row["max_inflight"]
    for field in (
        "host_journal_rtt_ms",
        "opening_ms",
        "workflow_ms",
        "latest_open_ms",
        "commit_us",
        "ack_us",
    ):
        latencies = data["latency_us"].get(
            field.removesuffix("_us"),
            data.get(field, {}),
        )
        for p in ("p50", "p95", "p99"):
            row[field + "_" + p] = latencies.get(p)
    for category in SQL:
        for unit in ("calls", "rows", "ms"):
            row[category + "_" + unit] = data["sql"].get(category, {}).get(unit, 0)
    difference = metrics(data["after"]) - metrics(data["before"])
    for kind in COUNTERS:
        row[kind] = difference[
            f'queuecumber_subscription_{kind}_total{{driver="rabbitmq"}}'
        ]
    for gauge in ("inflight", "inflight_bytes", "projecting", "opening"):
        require(
            metrics(data["after"])["queuecumber_subscription_" + gauge] == 0,
            data["mode"],
            "drained " + gauge,
        )
    row["redeliveries"] = row["received"] - row["published"]
    if data["mode"] == "P":
        # The induced 800 ms lock outlasts the 500 ms lock timeout.
        # A retry starts a new channel and cannot drop the previous delivery.
        require(row["unknown"] > 0 or row["lock_samples"] > 0, "P", "blocked journal")
        require(
            row["reconnects"] == row["channel_opens"] - row["instances"],
            "P",
            "recovery",
        )
    if data["published"]:
        require(
            row["redeliveries"] == (row["unknown"] if data["mode"] == "P" else 0)
            and row["invalid"] == row["rejected"] == row["failed"] == 0
            and row["ignored"] == row["published"] - row["matches"]
            and row["accepted"] == row["matches"],
            data["mode"],
            "settlement counters",
        )
    return row


def budgets(medians: dict) -> list[dict]:
    """Positive percentage points indicate a regression, including throughput loss."""
    checks = []
    for base, new, field, limit, sense in (
        ("B0", "B1", "workflows_per_second", 5, -1),
        ("B0", "B1", "workflow_ms_p99", 5, 1),
        ("B1", "M", "workflow_ms_p99", 10, 1),
    ):
        old = medians[base][field]
        current = medians[new][field]
        change = sense * (current - old) * 100 / old
        checks.append(
            {
                "base": base,
                "new": new,
                "field": field,
                "limit": limit,
                "regression": round(change, 4),
                "passed": change <= limit or math.isclose(change, limit),
            },
        )
    return checks


def summarize(path: Path, modes: tuple[str, ...] = MODES) -> tuple[list[dict], dict]:
    """Only combine repetitions from one host, environment and pair of builds."""
    rows = []
    images = {}
    settings = {}
    for mode in modes:
        for rep in range(REPEATS):
            data = json.loads((path / f"{mode}-{rep}.json").read_bytes())
            validate(data, mode, rep)
            version = "baseline" if mode == "B0" else "candidate"
            require(
                images.setdefault(version, data["image_id"]) == data["image_id"],
                mode,
                "mixed image",
            )
            for key in ("docker", "resources", "pg_version", "control_rate"):
                require(
                    settings.setdefault(key, data[key]) == data[key],
                    mode,
                    "inconsistent configuration",
                )
            rows.append(flatten(data))
    require(images["baseline"] != images["candidate"], "B0", "image comparison")
    medians = {}
    tails = {}
    for mode in modes:
        group = [r for r in rows if r["mode"] == mode]
        values = {
            k: [r[k] for r in group if r[k] is not None]
            for k in group[0]
            if k not in {"mode", "repeat"}
        }
        medians[mode] = {k: median(v) if v else None for k, v in values.items()}
        tails[mode] = values["workflow_ms_p99"]
    for key in ("rust_processes", "python_processes", "pg_sessions"):
        require(medians["B1"][key] <= medians["B0"][key], "B1", f"extra {key}")
    return rows, {
        "images": images,
        "settings": settings,
        "medians": medians,
        "workflow_p99_samples_ms": tails,
        "handover_seconds": percentiles(
            [r["owner_transfer_s"] for r in rows if r["owner_transfer_s"] is not None],
        ),
        "budgets": budgets(medians),
    }


def render(result: dict) -> str:
    """List each scatter sample and identify any required repeat."""
    lines = [
        "# Managed subscription measurements",
        "",
        (
            "Reproduce with `make bench-subscriptions` in a fresh checkout, then run "
            "`python -m bench.subscription_report reports/ms4/matrix`."
        ),
        "",
        (
            "Each row shows medians across three 300 s windows after a 60 s warmup. "
            "Five workers share one PostgreSQL journal. One hundred queues "
            "span two brokers. "
            "The fixed rate of 25 workflows/s does not measure saturation."
        ),
        "",
        (
            "| Mode | Unique | Dispatch | Lease updates / rows | Workflow p99 ms "
            "(all) | Commit p99 µs | ACK p99 µs | Rust / Python / PG CPU s | "
            "PSS MiB | WAL MiB |"
        ),
        "| --- | ---: | ---: | ---: | --- | ---: | ---: | --- | ---: | ---: |",
    ]
    for mode, row in result["medians"].items():
        tails = ", ".join(str(s) for s in result["workflow_p99_samples_ms"][mode])
        lines.append(
            f"| {mode} | {row['unique']} | {row['dispatch_calls']} | "
            f"{row['renew_calls']} / {row['renew_rows']} "
            f"| {tails or '—'} | {row['commit_us_p99'] or '—'} | "
            f"{row['ack_us_p99'] or '—'} "
            f"| {row['rust_cpu_s']:.2f} / {row['python_cpu_s']:.2f} / "
            f"{row['pg_cpu_seconds']:.2f} "
            f"| {(row['rust_pss_kib'] + row['python_pss_kib']) / 1024:.1f} | "
            f"{row['wal_bytes'] / 2**20:.1f} |",
        )
    lines.extend(["", "## Regression checks", ""])
    for check in result["budgets"]:
        status = "Passed" if check["passed"] else "Exceeded, repeat and investigate"
        lines.append(
            f"- {check['new']} vs {check['base']} {check['field']} regression "
            f"{check['regression']:+.2f}% (limit {check['limit']}%). "
            f"{status}.",
        )
    lines.extend(
        [
            "",
            (
                "Commit and ACK values use histogram upper bounds. ACK ends at "
                "the socket write. "
                "CPU and PSS aggregate workers, excluding the dead worker in R-owner. "
                "The sum of cgroup peaks is an upper bound. Nested SQL "
                "includes time already present in top-level calls. "
                "The CSV includes every window. The raw JSON files include "
                "all samples, distribution and resource settings."
            ),
            "",
        ],
    )
    return "\n".join(lines)


def main() -> None:
    """Write strict machine-readable measurements and a human-readable report."""
    parser = argparse.ArgumentParser()
    parser.add_argument("directory", type=Path)
    parser.add_argument(
        "--recheck",
        action="store_true",
        help="Report only the repeated B0, B1 and M comparison",
    )
    args = parser.parse_args()
    path = args.directory
    rows, result = summarize(path, ("B0", "B1", "M") if args.recheck else MODES)
    with (path / "summary.csv").open("w", newline="") as stream:
        writer = csv.DictWriter(stream, fieldnames=list(rows[0]))
        writer.writeheader()
        writer.writerows(rows)
    (path / "summary.json").write_text(
        json.dumps(result, indent=2, allow_nan=False) + "\n",
    )
    (path / "summary.md").write_text(render(result))
    if not all(check["passed"] for check in result["budgets"]):
        message = "Budget exceeded. Review summary.md and repeat the comparison."
        raise SystemExit(message)


if __name__ == "__main__":
    main()
