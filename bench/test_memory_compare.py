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


@pytest.mark.parametrize(
    "fault",
    ["none", "failure", "retry", "duplicate", "restart", "gap", "logs"],
)
def test_accounting(monkeypatch: pytest.MonkeyPatch, fault: str) -> None:
    case, attempts = CASES[0]
    lab = Mock()
    lab.drive_window.return_value = 10 if fault == "gap" else 0.5
    cursor = lab.db.execute.return_value
    cursor.fetchone.side_effect = [
        (case.count, case.count - int(fault == "failure"), 42, 54),
        (0 if fault == "logs" else 10, 1, 15),
    ]
    steps = ["", "", "", "s1", "s1" if fault == "duplicate" else "s2"]
    if fault == "retry":
        steps.append("s2")
    cursor.fetchall.side_effect = [
        [("select queuecumber.apply($1,$2)", 12, 3.5, 12)],
        [(True, steps, case.count)],
    ]
    monkeypatch.setattr(
        memory_compare,
        "_pg_ms",
        Mock(side_effect=[50, 50 + case.count * 3]),
    )
    sample = Mock(
        side_effect=[
            {
                "pids": ["1"],
                "pss_mib": 25,
                "cpu_ms": 10,
                "rust_ms": 2,
                "rust_pss_mib": 1,
            },
            {
                "pids": ["2" if fault == "restart" else "1"],
                "pss_mib": 20,
                "cpu_ms": 10 + 2 * case.count,
                "rust_ms": 2 + case.count,
                "rust_pss_mib": 3,
            },
        ],
    )
    if fault != "none":
        with pytest.raises(
            RuntimeError,
            match=r"Unexpected runs|Executor restart|Missing worker logs",
        ):
            _measure(lab, case, attempts, sample)
        return
    row = _measure(lab, case, attempts, sample)
    assert row["runs_s"] == 2 * case.count
    assert row["pss_mib"] == 25
    assert row["worker_ms"] == 2
    assert row["pg_ms"] == 3
    assert row["p95_ms"] == 42
    assert row["p99_ms"] == 54
    assert row["rust_ms"] == 1
    assert row["rust_pss_mib"] == 3
    assert row["logged_attempts"] == 10
    assert row["incomplete_logs"] == 1
    assert row["log_entries"] == 15
    assert row["worker_sql"] == [("select queuecumber.apply($1,$2)", 12, 3.5, 12)]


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
            "memory-paired.csv",
            ("baseline", "candidate"),
            4,
            "Worker and PostgreSQL CPU at fixed capacity",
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
    cases = CASES
    metrics = METRICS
    if filename == "memory-paired.csv":
        cases = memory_compare.PAIRED_CASES
        metrics = (*metrics, "p99_ms", "rust_ms", "rust_pss_mib")
        for r in rows:
            assert float(r["p99_ms"]) >= float(r["p95_ms"])
            assert 0 < float(r["rust_ms"]) <= float(r["worker_ms"])
            assert 0 < float(r["rust_pss_mib"]) <= float(r["pss_mib"])
            assert 0 < int(r["logged_attempts"]) <= int(r["attempts"])
            assert 0 < int(r["log_calls"]) <= int(r["log_rows"])
            if r["layout"] == "candidate":
                assert r["logged_attempts"] == r["attempts"]
                assert int(r["log_entries"]) == 2 * int(r["attempts"])
                assert int(r["incomplete_logs"]) == 0
    assert len(rows) == rounds * len(cases) * len(layouts)
    section = report.split(f"## {heading}\n", 1)[1].split("\n## ", 1)[0]
    for case, attempts in cases:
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
                assert all(float(trial[k]) > 0 for k in metrics)
            values = [f"{median(float(r[k]) for r in trials):.2f}" for k in metrics]
            assert "| " + " | ".join([case.label, layout, *values]) + " |" in section


def test_paired_targets_use_unrounded_per_case_medians() -> None:
    base = dict.fromkeys((*METRICS, "p99_ms"), 100.0)
    target = base | {"pss_mib": 90.0, "worker_ms": 90.0, "pg_ms": 95.0}
    assert not memory_compare.missed_targets(base, target)
    for metric, threshold in target.items():
        delta = -0.001 if metric == "runs_s" else 0.001
        assert memory_compare.missed_targets(
            base,
            target | {metric: threshold + delta},
        ) == [metric]
