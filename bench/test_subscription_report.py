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


def test_ac25_subscription_pool_and_renewal_budgets() -> None:
    data = {
        "mode": "I3",
        "repeat": 0,
        "workers": 5,
        "seconds": 300,
        "instances": 100,
        "connections": 100,
        "channel_opens": 100,
        "pg_sessions": 26,
        "source_sessions": 5,
        "smoke": False,
        "extra": 0,
        "missing": 0,
        "resources": {"warmup_seconds": 60, "control_pool": 1, "dispatch_pool": 4},
        "workflow_count": 0,
        "sql": {"renew": {"calls": 100, "rows": 2000}},
        "observed_renew_rows": 6000,
        "distribution": [(0, [20] * 5)],
        "matches": 0,
        "published": 0,
        "unique": 0,
        "duplicates": 0,
    }
    validate(data, "I3", 0)
    for change in (
        {"source_sessions": 16},
        {"sql": {"renew": {"calls": 300, "rows": 6000}}},
        {"observed_renew_rows": 2000},
    ):
        with pytest.raises(ValueError, match="I3"):
            validate(data | change, "I3", 0)
