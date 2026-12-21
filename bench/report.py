# SPDX-FileCopyrightText: Queuecumber contributors

"""AC-706. Summarize selected lab directories without starting a lab."""

import argparse
import re
from pathlib import Path

from bench.audit import audit, compare, read_rows
from bench.cold import REASONS, REPEATS, durations
from bench.impact import impact
from bench.limits import (
    MIN_WARM_RUNS,
    RECOVERY_TARGET_SECONDS,
    RECOVERY_TRIALS,
    SOAK_MINUTES,
    VISIBILITY_P95_MS,
)
from bench.load import quantiles
from bench.pg_stats import postgres_table

LATENCIES = (
    "sdk_python",
    "commit_python",
    "sdk_commit",
    "queue",
    "executor",
    "end_to_end",
    "timer",
)
SERIES = [
    f"{n}-{kind}{suffix}"
    for n in (1, 2, 4, 8)
    for kind in ("empty", "io")
    for suffix in ("", "-burst")
]
REQUIRED = ["warmup", *SERIES, "soak", "observers-0", "observers-1", "observers-10"]


def environment(folder: Path) -> tuple[str, str, str]:
    """Identify the host, Python and database versions."""
    log = folder / "commands.log"
    if not log.exists():
        return "—", "—", "—"
    text = log.read_text()

    def find(pattern: str) -> str:
        match = re.search(pattern, text, re.MULTILINE)
        return match[1] if match else "—"

    return (
        find(r"^git rev-parse HEAD\n([a-f0-9]{12})"),
        find(r"^Python (\d+\.\d+\.\d+)"),
        find(r"^docker info --format .*\n([\d. ]+)"),
    )


def percentiles(values: dict) -> str:
    """Summarize the observed latency distribution."""
    return " / ".join(str(values.get(p, "—")) for p in ("p50", "p95", "p99"))


def _warm_path(row: dict, targets: list[str], missing: list[str]) -> None:
    name, ms = row["name"], row["ms"]
    if name == "1-empty":
        if row["runs"] < MIN_WARM_RUNS:
            missing.append("Warm path — fewer than 10 000 runs")
        for key, limit in [("p95", 50), ("p99", 150)]:
            value = ms.get("sdk_python", {}).get(key)
            if value is not None and value > limit:
                targets.append(
                    f"{name} — {key} {value} ms with target ≤ {limit} ms",
                )


def format_empty_claims(delta: str | int) -> str:
    """Preserve the raw delta, but flag a lagging PostgreSQL function counter."""
    return str(delta) if int(delta) >= 0 else "n/a (counter lag)"


def profile_tables(
    rows: list[dict],
    profiles: set[str],
    missing: list[str],
    targets: list,
) -> list[str]:
    """Format the throughput and latency tables."""
    details = []
    if rows:
        details.append(
            "Series | Runs | Target/s | Actual/s | Queue | Drain, s | WAL, "
            "B/run | Empty claims ≈ | Lost leases | Errors | Open | Missing "
            "logs\n"
            "---|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:\n"
            + "\n".join(
                f"{r['name']} | {r['runs']} | {r['target']:g} | "
                f"{r['throughput']:.2f} | {r['backlog']} | "
                f"{r['drain_seconds']:.2f} | {r['wal_per_run']:.0f} | "
                f"{format_empty_claims(r['empty_claims'])} | "
                f"{r['expired']} | {r['errors']} | "
                f"{r['open']} | {r['missing_logs']}"
                for r in rows
            ),
        )
        timing = [
            (
                "Series | SDK → Python | Commit → Python | SDK → commit | Queue | "
                "Executor | End to end | Timer | Uncertainty, ms"
            ),
            "---|---|---|---|---|---|---|---|---:",
        ]
        for row in rows:
            name, ms = row["name"], row["ms"]
            if name in profiles and name in REQUIRED:
                msg = f"Duplicate series {name}. Choose one run."
                raise ValueError(msg)
            profiles.add(name)
            if row["errors"] or row["open"] or not row["runs"]:
                msg = f"{name} — check the number of completed runs"
                raise ValueError(msg)
            if name in REQUIRED:
                missing.extend(
                    f"{name} — no quantiles {key}"
                    for key in LATENCIES
                    if not all(p in ms.get(key, {}) for p in ("p50", "p95", "p99"))
                )
                if row["missing_logs"]:
                    missing.append(
                        f"{name} — missing logs for {row['missing_logs']} runs",
                    )
            _warm_path(row, targets, missing)
            timing.append(
                " | ".join(
                    [
                        name,
                        *(percentiles(ms.get(k, {})) for k in LATENCIES),
                        f"{row['clock_error_ms']:.3f}",
                    ],
                ),
            )
        details.append("\n".join(timing))
    return details


def resource_table(data: list[dict]) -> str:
    """Format the per-minute resource samples."""
    return (
        "Minute | Workers | CPU total, % | Docker memory per worker | Total "
        "RSS per worker, KiB | Connections | "
        "Queue\n---:|---:|---:|---|---|---:|---:\n"
        + "\n".join(
            f"{(s['at'] - data[0]['at']) / 60:.1f} | {len(s['workers'])} | "
            f"{sum(float(w['CPUPerc'].rstrip('%')) for w in s['workers']):.1f} | "
            + ", ".join(w["MemUsage"].split(" / ")[0] for w in s["workers"])
            + " | "
            + ", ".join(str(w.get("rss_kib", "—")) for w in s["workers"])
            + f" | {s['connections']} | {s['queue']}"
            for s in data
        )
    )


def cold_table(rows: list[dict], missing: list[str]) -> str:
    """Summarize the cold-start measurements."""
    labels = {
        "detection": "Demand detection",
        "container": "Detection to container startup",
        "postgres": "Core connection to PostgreSQL",
        "python": "Python startup to Ready",
        "claim": "Container startup to claim",
        "executor": "Claim to entry into Python",
        "total": "Ready to entry into Python",
    }
    groups = {reason: [] for reason in REASONS}
    seen = set()
    for row in rows:
        if row["run"] in seen:
            msg = "Duplicate cold start"
            raise ValueError(msg)
        seen.add(row["run"])
        if row["reason"] not in groups:
            msg = "Unknown wakeup source"
            raise ValueError(msg)
        groups[row["reason"]].append(durations(row))
    lines = [
        "## Compose cold start, ms",
        "",
        (
            "Connection to PostgreSQL and starting Python are "
            "included in time to claim. "
            "For fewer than 20 samples, p95 and p99 equal the maximum."
        ),
        "",
        "Cause | Samples | Stage | p50 / p95 / p99",
        "---|---:|---|---:",
    ]
    for reason, samples in groups.items():
        if len(samples) != REPEATS:
            missing.append(f"Cold start {reason} — {len(samples)} of {REPEATS}")
        if samples:
            for key, label in labels.items():
                values = quantiles(sample[key] for sample in samples)
                lines.append(
                    f"{reason} | {len(samples)} | {label} | {percentiles(values)}",
                )
    return "\n".join(lines) if rows else ""


def _resources(data: list[dict], details: list[str], missing: list[str]) -> None:
    previous = -1
    gaps = []
    for item in data:
        minute = item.get("minute", round((item["at"] - data[0]["at"]) / 60))
        if minute <= previous or not 0 <= minute < SOAK_MINUTES:
            msg = f"Duplicate minute or incorrect order in resources.jsonl — {minute}"
            raise ValueError(msg)
        gaps.extend(range(previous + 1, minute))
        previous = minute
    if gaps:
        missing.append("Missing minutes " + ", ".join(map(str, gaps)))
    details.append(resource_table(data))
    if any(
        not sample["workers"] or any("rss_kib" not in w for w in sample["workers"])
        for sample in data
    ):
        missing.append("Incomplete process RSS series")


def _events(
    folder: Path,
    data: list[dict],
    details: list[str],
    missing: list[str],
) -> None:
    for event, description in [
        ("rollout", "Build switch"),
        ("faults", "Worker loss"),
    ]:
        records = read_rows(folder, event)
        if not records:
            missing.append(f"{description} — missing record")
        if len(records) > 1:
            msg = f"{description} — duplicate event"
            raise ValueError(msg)
        for record in records:
            minute = (record["at"] - data[0]["at"]) / 60
            details.append(f"{description} at minute {minute:.1f}.")
            if event == "faults" and (comparison := impact(data, record, missing)):
                details.append(comparison)


def _measurements(
    folder: Path,
    recovery: dict,
    visibility: dict,
    missing: list[str],
) -> None:
    for row in read_rows(folder, "recovery"):
        if row["run"] in recovery:
            msg = "Duplicate recovery measurement"
            raise ValueError(msg)
        recovery[row["run"]] = row["seconds"]
    for row in read_rows(folder, "visibility"):
        n = row["observers"]
        if n in visibility:
            msg = f"Duplicate visibility measurement for {n}"
            raise ValueError(msg)
        compare(
            f"observers-{n}",
            "visibility",
            row.get("ms", {}),
            row["samples"],
            missing,
        )
        visibility[n] = row["samples"]


def _targets(
    recovery: dict,
    visibility: dict,
    details: list[str],
    targets: list[str],
    missing: list[str],
) -> None:
    if len(recovery) != RECOVERY_TRIALS:
        missing.append(f"Recovery — {len(recovery)} of {RECOVERY_TRIALS}")
    if recovery:
        details.append(f"## Recovery, s\n\n{percentiles(quantiles(recovery.values()))}")
        late = sum(t > RECOVERY_TARGET_SECONDS for t in recovery.values())
        if late:
            targets.append(
                f"Recovery exceeds {RECOVERY_TARGET_SECONDS} s — "
                f"{late} of {len(recovery)}",
            )
    for n in (1, 10):
        values = visibility.get(n, [])
        if len(values) != n * 25:
            missing.append(f"Visibility for {n} — {len(values)} of {n * 25} samples")
        if values:
            ms = quantiles(values)
            details.append(f"## Visibility for {n}, ms\n\n{percentiles(ms)}")
            if ms["p95"] > VISIBILITY_P95_MS:
                targets.append(
                    f"Visibility for {n} — p95 {ms['p95']} ms "
                    f"with target ≤ {VISIBILITY_P95_MS} ms",
                )


def _coverage(samples: list[dict], versions: set, missing: list[str]) -> None:
    if (
        samples
        and samples[-1]["at"] - samples[0]["at"] < (SOAK_MINUTES - 2) * 60
        and len(samples) >= SOAK_MINUTES
    ):
        missing.append("Minute samples do not cover the soak test")
    if len(versions) > 1:
        missing.append("Build versions differ. Compare the series separately.")
    if any("—" in pair for pair in versions):
        missing.append("Missing version of Python or Git HEAD")


def summarize(folders: list[Path]) -> tuple[str, list[str]]:
    """Build a report from measured results."""
    missing, targets, details = [], [], []
    profiles = set()
    seen_runs = set()
    cold = []
    recovery = {}
    visibility = {}
    samples = []
    versions = set()
    if len({folder.resolve() for folder in folders}) != len(folders):
        msg = "Directory specified twice"
        raise ValueError(msg)
    for folder in folders:
        if not folder.is_dir():
            msg = f"Missing directory {folder}"
            raise ValueError(msg)
        commit, python, host = environment(folder)
        versions.add((commit, python))
        details.extend(
            [
                f"## {folder.name}",
                (
                    "Git HEAD | Python | Docker (CPU, bytes RAM, "
                    f"version)\n---|---|---\n{commit} | {python} | {host}"
                ),
            ],
        )
        details.extend(
            (
                f"PostgreSQL {config.get('db_version', '—')} · Python SDK "
                f"{config.get('host_python', '—')} · "
                "Connections before load "
                f"{config.get('connections', '—')} · Image "
                f"`{config.get('image', '—')}`"
            )
            for config in read_rows(folder, "config")
        )
        rows = read_rows(folder, "profiles")
        details.extend(profile_tables(rows, profiles, missing, targets))
        result = audit(
            folder,
            rows,
            seen_runs,
            missing,
        )
        if rows:
            details.append(result)
            details.extend(postgres_table(read_rows(folder, "pg-series")))
        cold.extend(read_rows(folder, "cold"))
        _measurements(folder, recovery, visibility, missing)
        data = read_rows(folder, "resources")
        if data and not any(r["name"] == "smoke" for r in rows):
            if samples:
                msg = "Choose one soak test"
                raise ValueError(msg)
            samples = data
            _resources(data, details, missing)
            _events(folder, data, details, missing)
    absent = [name for name in REQUIRED if name not in profiles]
    if absent:
        missing.append("No series " + ", ".join(absent))
    if len(samples) != SOAK_MINUTES:
        missing.append(f"Minute samples — {len(samples)} of {SOAK_MINUTES}")
    if table := cold_table(cold, missing):
        details.append(table)
    _targets(recovery, visibility, details, targets, missing)
    _coverage(samples, versions, missing)
    summary = [
        "# Queuecumber load test",
        "## Data completeness",
        "\n".join(f"- {item}" for item in missing)
        or "All expected series are present.",
        "## Deviations from targets",
        "\n".join(f"- {item}" for item in targets) or "No overruns recorded yet.",
        (
            "Latencies in ms as p50 / p95 / p99. A dash indicates missing data. "
            "Git HEAD alone does not confirm a clean working tree. "
            "Acceptance requires checking the raw data against the test journal."
        ),
    ]
    return "\n\n".join(summary + details), missing


def main() -> None:
    """Run the benchmark driver and report its outcome."""
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("folders", type=Path, nargs="+")
    parser.add_argument(
        "--strict",
        action="store_true",
        help="Exit 1 on incomplete data",
    )
    args = parser.parse_args()
    try:
        text, missing = summarize(args.folders)
    except (ValueError, KeyError, TypeError, IndexError, OSError) as exc:
        parser.error(f"Data verification failed — {exc}")
    print(text)
    if args.strict and missing:
        raise SystemExit(1)


if __name__ == "__main__":
    main()
