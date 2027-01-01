# SPDX-FileCopyrightText: Queuecumber contributors

"""Acceptance gates for the managed subscription matrix."""

import pytest

from bench.subscription_report import budgets, resource_deltas, validate


def test_budgets_compare_medians_in_the_adverse_direction() -> None:
    data = {
        "B0": {"workflow_ms_p99": 10, "workflows_per_second": 100},
        "B1": {"workflow_ms_p99": 10.5, "workflows_per_second": 95},
        "M": {"workflow_ms_p99": 12, "workflows_per_second": 100},
    }
    assert [row["passed"] for row in budgets(data)] == [True, True, False]
    data["B1"]["workflows_per_second"] = 94
    assert not budgets(data)[0]["passed"]


def test_process_delta_excludes_a_dead_owner() -> None:
    proc = {"kind": "rust", "pid": 1, "cpu": 7, "Pss": 45, "Rss": 65, "fds": 2}
    snap = {"processes": [proc], "peak_bytes": 100, "memory_bytes": 90}
    newer = snap | {"processes": [proc | {"cpu": 9}]}
    row = resource_deltas(
        {"before": {"lost": snap, "alive": snap}, "after": {"alive": newer}},
    )
    assert row["rust_cpu_s"] == 2
    assert row["rust_pss_kib"] == 45
    assert row["workers_sampled"] == 1


@pytest.mark.parametrize(
    "change",
    [{"smoke": True}, {"extra": 1}, {"missing": 1}, {"mode": "B1"}, {"seconds": 290}],
)
def test_bad_row_rejected(change: dict) -> None:
    row = {
        "repeat": 0,
        "mode": "B0",
        "workers": 5,
        "seconds": 300.01,
        "instances": 0,
        "smoke": False,
        "extra": 0,
        "missing": 0,
        "resources": {"warmup_seconds": 60},
        "workflow_count": 7500,
        "sql": {},
        "matches": 0,
        "published": 0,
        "unique": 0,
        "duplicates": 0,
    }
    with pytest.raises(ValueError, match="B0"):
        validate(row | change, "B0", 0)
