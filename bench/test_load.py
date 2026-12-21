# SPDX-FileCopyrightText: Queuecumber contributors

"""Check the load generator and sample consistency."""

import csv
import json
from typing import TYPE_CHECKING

import pytest

from bench.cold import REASONS, REPEATS, durations, entry_time, startup
from bench.load import check, quantiles, rss_kib
from bench.report import LATENCIES, REQUIRED, format_empty_claims, summarize

if TYPE_CHECKING:
    from pathlib import Path


def test_ac706() -> None:
    assert quantiles(range(1, 101)) == {"p50": 50, "p95": 95, "p99": 99}

    with pytest.raises(ValueError, match="unaccounted run or non-unique outcome"):
        check(["expected"], [])
    with pytest.raises(ValueError, match="unaccounted run or non-unique outcome"):
        check(["a"], [("a", "SUCCEEDED", 2)])


def test_ac706_lagging_claim_counter() -> None:
    assert format_empty_claims("-3") == "n/a (counter lag)"
    assert format_empty_claims(0) == "0"
    assert format_empty_claims("123") == "123"


def test_ac706_partial_report(tmp_path: Path) -> None:
    text, missing = summarize([tmp_path])
    assert "0 of 360" in text
    assert "0 of 20" in text
    assert "1-empty-burst" in text
    assert missing
    with pytest.raises(ValueError, match="twice"):
        summarize([tmp_path, tmp_path])


def _journal(tmp_path: Path, profiles: list[dict]) -> tuple[list, list]:
    samples, timers = [], []
    with (
        (tmp_path / "runs.csv").open("w", newline="") as runs,
        (tmp_path / "history.csv").open("w", newline="") as history,
    ):
        run_writer, events = csv.writer(runs), csv.writer(history)
        run_writer.writerow(["run_id", "workflow", "status"])
        events.writerow(["run_id", "data"])
        for n in (1, 10):
            run_writer.writerow([f"watch-{n}", "cloud.observe.v1", "CANCELLED"])
        for profile in profiles:
            name = profile["name"]
            workflow = (
                "cloud.release.v1"
                if name == "soak" or "-io" in name
                else "cloud.empty.v1"
            )
            raw, probes = [], []
            for i in range(profile["runs"]):
                rid = f"{name}-{i}"
                raw.append(
                    [rid, 0, 0.01, 0.02, "1970-01-01T00:00:00.051000+00:00", 0.06],
                )
                if i % 50 == 0:
                    probes.append([f"probe-{rid}", "SUCCEEDED", 1, "4"])
            for item in raw + probes:
                run_writer.writerow(
                    [
                        item[0],
                        "cloud.clock.v1" if item[0].startswith("probe-") else workflow,
                        "SUCCEEDED",
                    ],
                )
                for event in ("WorkflowStarted", "WorkflowSucceeded"):
                    events.writerow([item[0], json.dumps({"event": event})])
            samples.append([name, raw])
            timers.append([name, probes])
    return samples, timers


def test_ac706_report_distinguishes_targets_from_missing_data(tmp_path: Path) -> None:
    def save(name: str, rows: list[dict]) -> None:
        (tmp_path / f"{name}.jsonl").write_text(
            "".join(json.dumps(row) + "\n" for row in rows),
        )

    (tmp_path / "commands.log").write_text(
        "git rev-parse HEAD\n"
        + "a" * 40
        + "\nPython 3.14.11\ndocker info --format stats\n10 123456 29.8.2\n",
    )
    ms = dict(zip(LATENCIES, (51, 41, 10, 10, 31, 60, 4), strict=True))
    row = {
        "target": 10,
        "throughput": 10,
        "runs": 10000,
        "backlog": 0,
        "drain_seconds": 0,
        "wal_per_run": 10,
        "empty_claims": 0,
        "expired": 0,
        "errors": 0,
        "open": 0,
        "missing_logs": 0,
        "clock_error_ms": 0.1,
        "ms": {
            key: dict.fromkeys(("p50", "p95", "p99"), value)
            for key, value in ms.items()
        },
    }
    profiles: list[dict] = [
        dict(row, name=name, runs=10000 if name == "1-empty" else 1)
        for name in REQUIRED
    ]
    samples, timers = _journal(tmp_path, profiles)
    save("samples", samples)
    save("timers", timers)
    save("profiles", profiles)

    cold = [
        {
            "reason": reason,
            "run": f"{reason}-{i}",
            "due": 1,
            "detected": 1.5,
            "container": 2,
            "claim": 3,
            "entered": 3.125,
            "db_us": 9000,
            "python_us": 500000,
        }
        for reason in REASONS
        for i in range(REPEATS)
    ]
    save("cold", cold)
    save("recovery", [{"run": str(i), "seconds": 41} for i in range(20)])
    save(
        "visibility",
        [
            {
                "observers": n,
                "samples": [2200] * (25 * n),
                "ms": dict.fromkeys(("p50", "p95", "p99"), 2200),
            }
            for n in (1, 10)
        ],
    )
    save("rollout", [{"at": 5400, "build": "b"}])
    save("faults", [{"at": 10800, "lost": "a"}])
    save(
        "resources",
        [
            {
                "at": 60 * i,
                "workers": [
                    {
                        "Container": cid,
                        "CPUPerc": "50%",
                        "MemUsage": "50MiB / 4GiB",
                        "rss_kib": 65321,
                    }
                    for cid in (("a", "b") if 90 <= i < 180 else ("b",))
                ],
                "connections": 5,
                "queue": 0,
            }
            for i in range(360)
        ],
    )
    text, missing = summarize([tmp_path])
    assert not missing
    assert "3.14.11" in text
    assert "p95 51 ms" in text
    assert "20 of 20" in text
    assert "p95 2200 ms" in text
    assert "50MiB" in text
    assert "51 / 51 / 51" in text
    assert "65321" in text
    assert "Build switch at minute 90.0" in text
    assert "Compose cold start" in text
    assert "2125.0 / 2125.0 / 2125.0" in text
    save("cold", cold[:-1])
    assert any("lease" in item for item in summarize([tmp_path])[1])
    save("cold", cold + cold[:1])
    with pytest.raises(ValueError, match="Duplicate cold"):
        summarize([tmp_path])
    save("cold", cold)
    save("rollout", [])
    assert "Build switch — missing record" in summarize([tmp_path])[1]
    save("rollout", [{"at": 5400, "build": "b"}])
    profiles[0]["ms"] = {}
    save("profiles", profiles)
    assert summarize([tmp_path])[1]
    save("profiles", profiles + profiles[:1])
    with pytest.raises(ValueError, match="Duplicate series"):
        summarize([tmp_path])
    profiles[0]["open"] = 1
    save("profiles", profiles)
    with pytest.raises(ValueError, match="completed"):
        summarize([tmp_path])


def test_ac706_process_rss() -> None:
    assert (
        rss_kib("PID RSS COMMAND\n1 512 queuecumber\n2 1.5m python\n3 1g python")
        == 512 + 1536 + 1024**2
    )
    with pytest.raises(ValueError, match="no worker processes"):
        rss_kib("PID RSS COMMAND\n")
    with pytest.raises(ValueError, match="invalid literal for int"):
        rss_kib("PID RSS COMMAND\n1 ? python")


def test_ac706_cold_boundaries() -> None:
    logs = (
        "worker db_connected elapsed_us=9000\nexecutor ready pool=workflow "
        "id=x pid=4 startup_us=500000"
    )
    db, python = startup(logs, "workflow")
    sample = {
        "due": 1,
        "detected": 1.5,
        "container": 2,
        "claim": 3,
        "entered": 3.125,
        "db_us": db,
        "python_us": python,
    }
    assert durations(sample) == {
        "detection": 500,
        "container": 500,
        "postgres": 9,
        "python": 500,
        "claim": 1000,
        "executor": 125,
        "total": 2125,
    }
    for invalid in (
        {"entered": 2},
        {"detected": 0},
        {"db_us": -1},
        {"claim": float("nan")},
    ):
        with pytest.raises(ValueError, match="Invalid cold start timeline"):
            durations(sample | invalid)
    with pytest.raises(ValueError, match="Missing or ambiguous startup for async_io"):
        startup(logs, "async_io")


def test_ac706_cold_entry_matches_one_attempt() -> None:
    started = {"message": "Started", "timestamp": "1970-01-01T00:00:02.500000+00:00"}
    logs = [started, {"message": "Finished"}]
    assert entry_time(logs, "a") == 2.5
    with pytest.raises(ValueError, match="Started"):
        entry_time(logs[1:], "a")
    with pytest.raises(ValueError, match="Started"):
        entry_time([*logs, started], "a")
