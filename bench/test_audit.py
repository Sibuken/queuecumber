# SPDX-FileCopyrightText: Queuecumber contributors

"""AC-706. Validate reports independently of generator output."""

import csv
import json
from typing import TYPE_CHECKING

import pytest

from bench.report import summarize

if TYPE_CHECKING:
    from pathlib import Path


@pytest.fixture
def series() -> dict:
    """Prepare a consistent series of raw benchmark measurements."""
    sample = ["a", 0, 0.01, 0.02, "1970-01-01T00:00:00.051000+00:00", 0.06]
    ms = {
        key: dict.fromkeys(("p50", "p95", "p99"), value)
        for key, value in {
            "sdk_python": 51,
            "commit_python": 41,
            "sdk_commit": 10,
            "queue": 10,
            "executor": 31,
            "end_to_end": 60,
            "timer": 4,
        }.items()
    }
    row = {
        "name": "smoke",
        "ms": ms,
        "target": 1,
        "runs": 2,
        "errors": 0,
        "open": 0,
        "backlog": 0,
        "missing_logs": 0,
        "drain_seconds": 0,
        "throughput": 1,
        "wal_per_run": 0,
        "empty_claims": 0,
        "expired": 0,
        "clock_error_ms": 0,
    }
    return {
        "profiles": [row],
        "samples": [["smoke", [sample, ["b", *sample[1:]]]]],
        "timers": [["smoke", [["probe", "SUCCEEDED", 1, "4"]]]],
    }


def render(folder: Path, series: dict) -> tuple[str, list[str]]:
    """Generate a report for the current test data."""
    for name, rows in series.items():
        (folder / f"{name}.jsonl").write_text(
            "".join(json.dumps(r) + "\n" for r in rows),
        )
    return summarize([folder])


def test_ac706_raw(tmp_path: Path, series: dict) -> None:
    assert "Verified runs 2" in render(tmp_path, series)[0]
    series["profiles"][0]["ms"]["sdk_python"]["p99"] = 50
    with pytest.raises(ValueError, match=r"sdk_python.*p99"):
        render(tmp_path, series)


@pytest.mark.parametrize("file", ["samples", "timers"])
def test_ac706_gap(tmp_path: Path, series: dict, file: str) -> None:
    series[file][0][1].pop()
    assert any(file in line for line in render(tmp_path, series)[1])


@pytest.mark.parametrize(
    "case",
    ["duplicate", "cross", "orphan", "repeat", "outcome", "logs", "nan"],
)
def test_ac706_corrupt(tmp_path: Path, series: dict, case: str) -> None:
    samples = series["samples"][0][1]
    timer = series["timers"][0][1][0]
    if case == "duplicate":
        samples[1][0] = "a"
    elif case == "cross":
        timer[0] = "a"
    elif case == "orphan":
        series["samples"][0][0] = "other"
    elif case == "repeat":
        series["samples"] *= 2
    elif case == "outcome":
        timer[2] = 2
    elif case == "logs":
        samples[0][4] = None
    else:
        samples[1][2] = float("nan")
    with pytest.raises(
        ValueError,
        match=r"duplicate or unknown series|invalid|duplicate or empty run_id",
    ):
        render(tmp_path, series)


def test_ac706_snapshot(tmp_path: Path, series: dict) -> None:
    assert any("runs.csv" in s for s in render(tmp_path, series)[1])
    (tmp_path / "runs.csv").write_text(
        "run_id,workflow,status\na,cloud.empty.v1,SUCCEEDED\nb,cloud.empty.v1,SUCCEEDED\nprobe,cloud.clock.v1,SUCCEEDED\n",
    )
    with (tmp_path / "history.csv").open("w", newline="") as stream:
        writer = csv.writer(stream)
        writer.writerow(["run_id", "data"])
        for rid in ("a", "b", "probe"):
            for event in ("WorkflowStarted", "WorkflowSucceeded"):
                writer.writerow([rid, json.dumps({"event": event})])
    assert "Verified against the database snapshot 3" in render(tmp_path, series)[0]
    series["samples"][0][1][0][0] = "replacement"
    with pytest.raises(ValueError, match=r"runs\.csv"):
        render(tmp_path, series)
    series["samples"][0][1][0][0] = "a"
    with (tmp_path / "history.csv").open("a", newline="") as stream:
        csv.writer(stream).writerow(["a", json.dumps({"event": "WorkflowSucceeded"})])
    with pytest.raises(ValueError, match=r"history\.csv"):
        render(tmp_path, series)


def test_ac706_visibility(tmp_path: Path, series: dict) -> None:
    series["visibility"] = [
        {"observers": 1, "samples": [5] * 25, "ms": {"p50": 5, "p95": 5, "p99": 6}},
    ]
    with pytest.raises(ValueError, match=r"visibility\.p99"):
        render(tmp_path, series)


def test_ac706_cross_folder_duplicate(tmp_path: Path, series: dict) -> None:
    render(tmp_path, series)
    other = tmp_path / "other"
    other.mkdir()
    render(other, series)
    with pytest.raises(ValueError, match="run_id"):
        summarize([tmp_path, other])


def test_ac706_minute_gaps_and_duplicates(tmp_path: Path) -> None:
    def sample(at: int) -> dict:
        return {
            "at": at,
            "workers": [{"CPUPerc": "5%", "MemUsage": "1MiB", "rss_kib": 1}],
            "queue": 0,
            "connections": 1,
        }

    _, missing = render(tmp_path, {"resources": [sample(t) for t in (0, 61, 181)]})
    assert any("Missing minutes 2" in line for line in missing)
    with pytest.raises(ValueError, match="Duplicate minute"):
        render(tmp_path, {"resources": [sample(t) for t in (0, 61, 62, 181)]})
