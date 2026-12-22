# SPDX-FileCopyrightText: Queuecumber contributors

"""Guard the capacity and accounting assumptions in the release comparison."""

import csv
from pathlib import Path
from statistics import median
from unittest.mock import Mock

import pytest

from bench import memory_compare
from bench.memory_compare import BALANCED, CASES, DEDICATED, METRICS, SHARED, _measure


@pytest.mark.parametrize("layout", [SHARED, BALANCED])
def test_equal_capacity(layout: dict) -> None:
    processes = layout["shared"]["processes"]
    shared = {
        name: slots * processes for name, slots in layout["shared"]["pools"].items()
    }
    shared["blocking_io"] = layout["blocking_io"]
    dedicated = {
        name: cfg if isinstance(cfg, int) else cfg["processes"] * cfg["slots"]
        for name, cfg in DEDICATED.items()
    }
    assert shared == dedicated == {"workflow": 4, "async_io": 8, "blocking_io": 8}
    assert {(case.window, case.group) for case, _ in CASES} == {(64, 16)}


@pytest.mark.parametrize("fault", ["none", "failure", "retry", "restart", "gap"])
def test_accounting(monkeypatch: pytest.MonkeyPatch, fault: str) -> None:
    case, attempts = CASES[0]
    lab = Mock()
    lab.drive_window.return_value = 10 if fault == "gap" else 0.5
    cursor = lab.db.execute.return_value
    cursor.fetchone.return_value = (
        case.count,
        case.count - int(fault == "failure"),
        42,
    )
    cursor.fetchall.return_value = [
        ("DONE", attempts * case.count + int(fault == "retry")),
    ]
    monkeypatch.setattr(
        memory_compare,
        "_pg_ms",
        Mock(side_effect=[50, 50 + case.count * 3]),
    )
    sample = Mock(
        side_effect=[
            {"pids": ["1"], "pss_mib": 25, "cpu_ms": 10},
            {
                "pids": ["2" if fault == "restart" else "1"],
                "pss_mib": 20,
                "cpu_ms": 10 + 2 * case.count,
            },
        ],
    )
    if fault != "none":
        with pytest.raises(RuntimeError, match=r"Unexpected runs|Executor restart"):
            _measure(lab, case, attempts, sample)
        return
    row = _measure(lab, case, attempts, sample)
    assert row["runs_s"] == 2 * case.count
    assert row["pss_mib"] == 25
    assert row["worker_ms"] == 2
    assert row["pg_ms"] == 3
    assert row["p95_ms"] == 42


@pytest.mark.parametrize(
    ("filename", "layouts", "rounds", "heading"),
    [
        (
            "memory-results.csv",
            ("master", "dedicated", "shared", "upb"),
            4,
            "Measurements",
        ),
        (
            "memory-balanced.csv",
            ("master", "balanced"),
            4,
            "Check the CPU latency trade-off",
        ),
        (
            "memory-automatic.csv",
            ("old-default", "old-auto", "default"),
            3,
            "Automatic pool selection",
        ),
    ],
)
def test_published_medians(
    filename: str,
    layouts: tuple[str, ...],
    rounds: int,
    heading: str,
) -> None:
    report = Path(__file__).with_name("memory.md").read_text()
    with Path(__file__).with_name(filename).open(newline="") as source:
        rows = list(csv.DictReader(source))
    assert len(rows) == rounds * len(CASES) * len(layouts)
    section = report.split(f"## {heading}\n", 1)[1].split("\n## ", 1)[0]
    for case, attempts in CASES:
        for layout in layouts:
            trials = [
                r for r in rows if r["case"] == case.label and r["layout"] == layout
            ]
            assert sorted(int(r["round"]) for r in trials) == list(range(1, rounds + 1))
            for trial in trials:
                assert int(trial["runs"]) == case.count
                assert int(trial["attempts"]) == attempts * case.count
                assert float(trial["runs_s"]) == pytest.approx(
                    case.count / float(trial["seconds"]),
                )
                assert all(float(trial[k]) > 0 for k in METRICS)
            values = [f"{median(float(r[k]) for r in trials):.2f}" for k in METRICS]
            assert "| " + " | ".join([case.label, layout, *values]) + " |" in section
