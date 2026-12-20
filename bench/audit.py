"""AC-706. Reconstruct latency distributions from persisted measurements."""

import csv
import json
import math
from collections import Counter
from datetime import datetime
from pathlib import Path


def indexed(rows, file, profiles):
    result = {}
    for name, records in rows:
        if name in result or name not in profiles:
            raise ValueError(f"{file} — duplicate or unknown series {name}")
        result[name] = records
    return result


def compare(
    name: str, key: str, declared: dict, values: list[float], missing: list[str]
) -> None:
    if not all(math.isfinite(x) for x in values):
        raise ValueError(f"{name} — invalid value {key}")
    if not values and declared:
        raise ValueError(f"{name} — no source values for {key}")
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
            raise ValueError(
                f"{name} — {key}.{field} reported {declared[field]}, observed {actual}"
            )


def snapshot(
    folder: Path, expected: dict[str, str], observers: int, missing: list[str]
) -> str:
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
                raise ValueError(f"runs.csv — duplicate run {rid}")
            seen.add(rid)
            if (
                row["workflow"] == "cloud.observe.v1"
                and row["status"] == "CANCELLED"
                and rid not in expected
            ):
                observers -= 1
                continue
            if row["status"] != "SUCCEEDED" or expected.get(rid) != row["workflow"]:
                raise ValueError(f"runs.csv — unexpected run or outcome {rid}")
    if observers or expected.keys() - seen:
        raise ValueError("runs.csv — run sets differ")
    started, succeeded = Counter(), Counter()
    with (folder / "history.csv").open(newline="") as stream:
        for row in csv.DictReader(stream):
            rid = row["run_id"]
            if rid not in seen:
                raise ValueError(f"history.csv — unknown run {rid}")
            event = json.loads(row["data"])["event"]
            if event == "WorkflowStarted":
                started[rid] += 1
            elif event == "WorkflowSucceeded":
                succeeded[rid] += 1
    for rid in expected:
        if started[rid] != 1 or succeeded[rid] != 1:
            raise ValueError(
                f"history.csv — {rid}, starts {started[rid]}, outcomes {succeeded[rid]}"
            )
    return f" Verified against the database snapshot {len(expected)}."


def audit(
    folder: Path, rows, samples, timers, seen: set[str], missing: list[str]
) -> str:
    profiles = {row["name"]: row for row in rows}
    if len(profiles) != len(rows):
        raise ValueError("Duplicate series in profiles.jsonl")
    runs = indexed(samples, "samples", profiles)
    probes = indexed(timers, "timers", profiles)
    inventory = {}
    incomplete = False
    totals = {"samples": 0, "timers": 0}

    def validate(name, file, records, expected):
        nonlocal incomplete
        for record in records:
            rid = record[0]
            if not isinstance(rid, str) or not rid or rid in seen:
                raise ValueError(f"{name} — {file}, duplicate or empty run_id {rid}")
            seen.add(rid)
            if file == "timers":
                inventory[rid] = "cloud.clock.v1"
            elif name == "soak" or "-io" in name or "-True-" in name:
                inventory[rid] = "cloud.release.v1"
            else:
                inventory[rid] = "cloud.empty.v1"
        if len(records) > expected:
            raise ValueError(f"{name} — extra records {file}")
        if len(records) < expected:
            incomplete = True
            missing.append(f"{name} — {file} {len(records)} of {expected}")
            return False
        totals[file] += expected
        return True

    for name, profile in profiles.items():
        raw = runs.get(name, [])
        count = profile["runs"]
        complete = validate(name, "samples", raw, count)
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
                raise ValueError(f"{name} — invalid time {rid}")
            metrics["sdk_commit"].append((commit - start) * 1000)
            metrics["queue"].append((claim - commit) * 1000)
            metrics["end_to_end"].append((end - start) * 1000)
            if stamp is not None:
                entry = datetime.fromisoformat(stamp)
                if entry.tzinfo is None:
                    raise ValueError(f"{name} — missing time zone {rid}")
                for key, origin in (
                    ("sdk_python", start),
                    ("commit_python", commit),
                    ("executor", claim),
                ):
                    metrics[key].append((entry.timestamp() - origin) * 1000)
        if complete:
            if count - len(metrics["executor"]) != profile["missing_logs"]:
                raise ValueError(f"{name} — invalid missing log count")
            for key, values in metrics.items():
                compare(name, key, profile["ms"].get(key, {}), values, missing)
        stride = max(1, round(profile["target"] * 5))
        expected = 0 if name.startswith("search-") else (count + stride - 1) // stride
        raw_timers = probes.get(name, [])
        complete = validate(name, "timers", raw_timers, expected)
        delays = []
        for rid, status, outcomes, delay in raw_timers:
            ms = float(delay)
            if (
                status != "SUCCEEDED"
                or outcomes != 1
                or not math.isfinite(ms)
                or ms < 0
            ):
                raise ValueError(f"{name} — invalid timer {rid}")
            delays.append(ms)
        if complete:
            compare(name, "timer", profile["ms"].get("timer", {}), delays, missing)
    result = f"Verified runs {totals['samples']}, timers {totals['timers']}."
    if rows and not incomplete:
        observers = len(profiles.keys() & {"observers-1", "observers-10"})
        result += snapshot(folder, inventory, observers, missing)
    return result
