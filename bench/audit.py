# SPDX-FileCopyrightText: Queuecumber contributors

"""AC-706. Reconstruct latency distributions from persisted measurements."""

import csv
import json
import math
from collections import Counter
from dataclasses import dataclass, field
from datetime import datetime
from typing import TYPE_CHECKING

if TYPE_CHECKING:
    from pathlib import Path


def read_rows(folder: Path, name: str) -> list:
    """Read the JSON lines artifact when available."""
    path = folder / f"{name}.jsonl"
    if not path.exists():
        return []
    with path.open() as stream:
        return [json.loads(line) for line in stream if line.strip()]


def indexed(rows: list[tuple], file: str, profiles: dict) -> dict:
    """Index measurements by series and reject duplicates."""
    result = {}
    for name, records in rows:
        if name in result or name not in profiles:
            msg = f"{file} — duplicate or unknown series {name}"
            raise ValueError(msg)
        result[name] = records
    return result


def compare(
    name: str,
    key: str,
    declared: dict,
    values: list[float],
    missing: list[str],
) -> None:
    """Check the reported latency against the raw measurements."""
    if not all(math.isfinite(x) for x in values):
        msg = f"{name} — invalid value {key}"
        raise ValueError(msg)
    if not values and declared:
        msg = f"{name} — no source values for {key}"
        raise ValueError(msg)
    values = sorted(values)
    for p in (50, 95, 99):
        if not values:
            break
        # Nearest rank using integer arithmetic, independent of bench.load.
        rank = (p * len(values) + 99) // 100
        actual = round(values[rank - 1], 3)
        field = f"p{p}"
        if field not in declared:
            missing.append(f"{name} — missing {key}.{field}")
        elif declared[field] != actual:
            msg = (
                f"{name} — {key}.{field} reported {declared[field]}, observed {actual}"
            )
            raise ValueError(msg)


def _history(folder: Path, seen: set[str], expected: dict[str, str]) -> None:
    started, succeeded = Counter(), Counter()
    with (folder / "history.csv").open(newline="") as stream:
        for row in csv.DictReader(stream):
            rid = row["run_id"]
            if rid not in seen:
                msg = f"history.csv — unknown run {rid}"
                raise ValueError(msg)
            event = json.loads(row["data"])["event"]
            if event == "WorkflowStarted":
                started[rid] += 1
            elif event == "WorkflowSucceeded":
                succeeded[rid] += 1
    for rid in expected:
        if started[rid] != 1 or succeeded[rid] != 1:
            msg = (
                f"history.csv — {rid}, starts {started[rid]}, outcomes {succeeded[rid]}"
            )
            raise ValueError(msg)


def snapshot(
    folder: Path,
    expected: dict[str, str],
    observers: int,
    missing: list[str],
) -> str:
    """Compare the recorded workload with the journal snapshot."""
    absent = [
        name for name in ("runs.csv", "history.csv") if not (folder / name).is_file()
    ]
    if absent:
        missing.append(f"{folder.name} — missing snapshot " + ", ".join(absent))
        return ""
    seen = set()
    with (folder / "runs.csv").open(newline="") as stream:
        for row in csv.DictReader(stream):
            rid = row["run_id"]
            if rid in seen:
                msg = f"runs.csv — duplicate run {rid}"
                raise ValueError(msg)
            seen.add(rid)
            if (
                row["workflow"] == "cloud.observe.v1"
                and row["status"] == "CANCELLED"
                and rid not in expected
            ):
                observers -= 1
                continue
            if row["status"] != "SUCCEEDED" or expected.get(rid) != row["workflow"]:
                msg = f"runs.csv — unexpected run or outcome {rid}"
                raise ValueError(msg)
    if observers or expected.keys() - seen:
        msg = "runs.csv — run sets differ"
        raise ValueError(msg)
    _history(folder, seen, expected)
    return f" Verified against the database snapshot {len(expected)}."


def _latencies(name: str, raw: list[tuple]) -> dict:
    metrics = {
        key: []
        for key in (
            "sdk_commit",
            "queue",
            "end_to_end",
            "sdk_python",
            "commit_python",
            "executor",
        )
    }
    for rid, start, commit, claim, stamp, end in raw:
        if (
            not all(math.isfinite(x) for x in (start, commit, claim, end))
            or not commit <= claim <= end
        ):
            msg = f"{name} — invalid time {rid}"
            raise ValueError(msg)
        metrics["sdk_commit"].append((commit - start) * 1000)
        metrics["queue"].append((claim - commit) * 1000)
        metrics["end_to_end"].append((end - start) * 1000)
        if stamp is not None:
            entry = datetime.fromisoformat(stamp)
            if entry.tzinfo is None:
                msg = f"{name} — missing time zone {rid}"
                raise ValueError(msg)
            for key, origin in (
                ("sdk_python", start),
                ("commit_python", commit),
                ("executor", claim),
            ):
                metrics[key].append((entry.timestamp() - origin) * 1000)
    return metrics


def _delays(name: str, raw_timers: list[tuple]) -> list[float]:
    delays = []
    for rid, status, outcomes, delay in raw_timers:
        ms = float(delay)
        if status != "SUCCEEDED" or outcomes != 1 or not math.isfinite(ms) or ms < 0:
            msg = f"{name} — invalid timer {rid}"
            raise ValueError(msg)
        delays.append(ms)
    return delays


@dataclass
class _Audit:
    seen: set[str]
    missing: list[str]
    inventory: dict[str, str] = field(default_factory=dict)
    incomplete: bool = False
    totals: dict[str, int] = field(default_factory=lambda: {"samples": 0, "timers": 0})

    def validate(
        self,
        name: str,
        file: str,
        records: list[tuple],
        expected: int,
    ) -> bool:
        for record in records:
            rid = record[0]
            if not isinstance(rid, str) or not rid or rid in self.seen:
                msg = f"{name} — {file}, duplicate or empty run_id {rid}"
                raise ValueError(msg)
            self.seen.add(rid)
            if file == "timers":
                self.inventory[rid] = "cloud.clock.v1"
            elif name == "soak" or "-io" in name or "-True-" in name:
                self.inventory[rid] = "cloud.release.v1"
            else:
                self.inventory[rid] = "cloud.empty.v1"
        if len(records) > expected:
            msg = f"{name} — extra records {file}"
            raise ValueError(msg)
        if len(records) < expected:
            self.incomplete = True
            self.missing.append(f"{name} — {file} {len(records)} of {expected}")
            return False
        self.totals[file] += expected
        return True


def audit(
    folder: Path,
    rows: list[dict],
    seen: set[str],
    missing: list[str],
) -> str:
    """Reconcile report totals with the captured measurements."""
    profiles = {row["name"]: row for row in rows}
    if len(profiles) != len(rows):
        msg = "Duplicate series in profiles.jsonl"
        raise ValueError(msg)
    runs = indexed(read_rows(folder, "samples"), "samples", profiles)
    probes = indexed(read_rows(folder, "timers"), "timers", profiles)
    counts = _Audit(seen, missing)

    for name, profile in profiles.items():
        raw = runs.get(name, [])
        count = profile["runs"]
        complete = counts.validate(name, "samples", raw, count)
        metrics = _latencies(name, raw)
        if complete:
            if count - len(metrics["executor"]) != profile["missing_logs"]:
                msg = f"{name} — invalid missing log count"
                raise ValueError(msg)
            for key, values in metrics.items():
                compare(name, key, profile["ms"].get(key, {}), values, missing)
        stride = max(1, round(profile["target"] * 5))
        expected = 0 if name.startswith("search-") else (count + stride - 1) // stride
        raw_timers = probes.get(name, [])
        complete = counts.validate(name, "timers", raw_timers, expected)
        delays = _delays(name, raw_timers)
        if complete:
            compare(name, "timer", profile["ms"].get("timer", {}), delays, missing)
    result = (
        f"Verified runs {counts.totals['samples']}, timers {counts.totals['timers']}."
    )
    if rows and not counts.incomplete:
        observers = len(profiles.keys() & {"observers-1", "observers-10"})
        result += snapshot(folder, counts.inventory, observers, missing)
    return result
