# SPDX-FileCopyrightText: Queuecumber contributors

"""Check workload reconciliation, counter boundaries and predeclared budgets."""

import json
from copy import deepcopy
from pathlib import Path
from uuid import uuid4

import pytest
from sqlalchemy.pool import AsyncAdaptedQueuePool, NullPool

from examples.benchmark.orders import pool_study
from examples.benchmark.orders.check import evaluate, review
from examples.benchmark.orders.jobs import order_database
from examples.benchmark.orders.observations import COUNTERS, observations
from examples.benchmark.orders.pool_stats import distribution, worker_metrics
from examples.benchmark.orders.stats import totals

TARGETS = json.loads(Path("examples/benchmark/orders/targets.json").read_text())


def trial() -> dict:
    run = str(uuid4())
    db = dict.fromkeys(COUNTERS, 0) | {
        "reset": None,
        "connections": 3,
        "active": 1,
        "waiting": 0,
    }
    end = db | {"wal": 2048, "connections": 2, "blks_read": 1, "blks_hit": 9}
    return {
        "start": 10,
        "engine": "queuecumber",
        "requests": [{"run_id": run}],
        "orders": [{}, {}],
        "runs": [
            {
                "run_id": run,
                "state": "SUCCEEDED",
                "submitted": 10.1,
                "started": 10.2,
                "finished": 10.5,
            },
        ],
        "samples": [
            {"time": 0, "postgres": {"backend": db, "orders": db}},
            {"time": 1, "postgres": {"backend": end, "orders": end}},
        ],
    }


def test_postgres_deltas_exclude_idle_intervals() -> None:
    first, second = trial(), trial()
    for sample in second["samples"]:
        sample["postgres"]["backend"]["wal"] += 1_000_000
    result = observations([first, second])
    assert result["completed"] == 2
    assert result["peak_open"] == 1
    assert result["workflows_s"] == 2
    assert result["queue_ms"]["p95"] == 100
    db = result["postgres"]["backend"]
    assert db["wal"] == 4096
    assert db["wal_kib_s"] == 2
    assert db["wal_kib_per_workflow"] == 2
    assert db["wal_kib_per_order"] == 1
    assert db["peak"]["connections"] == 3
    assert db["hit_pct"] == 90


@pytest.mark.parametrize(
    "changes",
    [
        {"state": "FAILED"},
        {"run_id": "00000000-0000-0000-0000-000000000001"},
        {"started": 11},
        {"finished": None},
    ],
)
def test_unverified_workflows_fail(changes: dict) -> None:
    row = trial()
    row["runs"][0].update(changes)
    with pytest.raises(ValueError, match="workflow"):
        observations([row])


def test_duplicate_terminal_and_counter_reset_fail() -> None:
    row = trial()
    row["runs"].append(row["runs"][0])
    with pytest.raises(ValueError, match="workflow IDs"):
        observations([row])
    row = trial()
    row["samples"][1]["postgres"]["backend"]["reset"] = 1
    with pytest.raises(ValueError, match="counters reset"):
        observations([row])


def result() -> dict:
    return observations([trial()]) | {
        "batch": 1,
        "orders_s": 13,
        "workflows_s": 12,
        "http_ms": {"p95": 150},
        "commit_ms": {"p95": 30000},
        "avg_cores": 2,
        "cpu_ms_per_order": 65,
        "peak_mib": 700,
        "components": {"journal": {"cpu_ms_per_order": 25}},
    }


def test_worst_round_and_relative_regressions() -> None:
    old, new = result(), result()
    new["rounds"] = [result() for _ in range(3)]
    assert all(c["passed"] for c in evaluate(new, old, TARGETS))
    new["rounds"][1]["postgres"]["orders"]["deadlocks"] = 1
    new["rounds"][2]["peak_mib"] += 1
    old["orders_s"] = 15
    failed = {
        c["metric"]: c.get("round")
        for c in evaluate(new, old, TARGETS)
        if not c["passed"]
    }
    assert failed == {"peak_mib": 3, "deadlocks": 2, "orders_s_ratio": None}


def test_mismatched_target_profile_rejected() -> None:
    config = TARGETS["profile"] | {
        "targets": TARGETS,
        "docker": "host",
        "versions": "sdk",
        "postgres": "15",
    }
    data = {"config": config, "results": [{}, {}]}
    other = deepcopy(data)
    other["config"]["concurrency"] = 1
    with pytest.raises(ValueError, match="Incompatible"):
        review(data, other, data)


def test_detect_cpu_reset_even_when_final_counter_recovers() -> None:
    samples = [
        {"time": t, "stats": {"worker": {"cpu_ns": cpu, "memory": 1024}}}
        for t, cpu in enumerate([20, 1, 25])
    ]
    with pytest.raises(ValueError, match="restarted"):
        totals(samples, 10)


def test_missing_container_in_every_sample_fails() -> None:
    samples = [
        {"time": t, "stats": {"worker": {"cpu_ns": t, "memory": 1024}}} for t in (1, 2)
    ]
    with pytest.raises(ValueError, match="expected containers"):
        totals(samples, 10, "queuecumber")


def test_ac706_histogram_merges_observations_before_percentiles() -> None:
    buckets = {"0.000001": 95, "0.001": 99, "+Inf": 100}
    result = distribution(buckets, 100, 0.1)
    assert result["p50_us"] == 1
    assert result["p95_us"] == 1
    assert result["p99_us"] == 1000
    assert result["mean_us"] == 1000
    assert distribution({"+Inf": 1}, 1, 10)["p99_us"] is None
    with pytest.raises(ValueError, match="histogram"):
        distribution(buckets, 99, 0.1)
    with pytest.raises(ValueError, match="histogram"):
        distribution({"0.1": 10, "+Inf": 9}, 9, 0.1)


def test_ac706_missing_worker_or_reset_rejected() -> None:
    with pytest.raises(ValueError, match="coverage"):
        worker_metrics([{"samples": [{"workers": [[]]}]}], 2)

    def sample(count: int) -> dict:
        lines = [
            f'queuecumber_postgres_pool_{k}{{pool="{pool}"}} 1'
            for pool in ("scheduler", "renewals", "tasks", "logs")
            for k in ("active", "idle", "capacity")
        ]
        lines.append(f'queuecumber_postgres_pool_created_total{{pool="tasks"}} {count}')
        return {"workers": [lines]}

    with pytest.raises(ValueError, match="counter reset"):
        worker_metrics([{"samples": [sample(5), sample(0)]}], 1)


def test_ac706_scale_study_requires_all_layouts_and_every_burst() -> None:
    reports = []
    for workers, processes, size in pool_study.LAYOUTS:
        config = dict.fromkeys(pool_study.ENVIRONMENT, "same") | {
            **pool_study.TARGETS["profile"],
            "pool_targets": pool_study.TARGETS,
            "workers": workers,
            "processes": processes,
            "slots_per_process": 1,
            "slots": {"async_io": processes},
            "order_pool_size": size,
        }
        trial_data = {
            "pools": {"tasks": {"discarded_total": 0, "wait": {"p99_us": 1}}},
            "postgres": {"orders": {"deadlocks": 0, "temp_bytes": 0}},
        }
        rows = [
            {
                "batch": batch,
                "orders_s": 100,
                "postgres": {"orders": {"sessions": 5 if size else 100}},
                "rounds": [deepcopy(trial_data) for _ in range(3)],
            }
            for batch in (1, 10)
        ]
        reports.append({"config": config, "run": str(len(reports)), "results": rows})
    assert pool_study.review(reports)["passed"]
    with pytest.raises(ValueError, match="Missing"):
        pool_study.review(reports[:-1])
    reports[1]["results"][0]["orders_s"] = 89
    reports[1]["results"][1]["postgres"]["orders"]["sessions"] = 26
    reports[2]["results"][0]["rounds"][2]["pools"]["tasks"]["discarded_total"] = 1
    reports[2]["results"][1]["rounds"][1]["pools"]["tasks"]["wait"]["p99_us"] = None
    verdict = pool_study.review(reports)
    assert not verdict["passed"]
    assert len(verdict["failures"]) == 4


async def test_ac706_pool_lifetime(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.delenv("DEMO_ORDER_POOL_SIZE", raising=False)
    async with order_database() as engine:
        assert engine is None
    monkeypatch.setenv("DEMO_ORDER_POOL_SIZE", "4")
    monkeypatch.setenv("DEMO_CARRIER_URL", "http://localhost")
    monkeypatch.setenv("QUEUECUMBER_OUTBOX_DSN", "postgresql://localhost/orders")
    async with order_database() as engine:
        assert engine is not None
        pool = engine.pool
        assert isinstance(pool, AsyncAdaptedQueuePool)
        assert pool.size() == 4
    assert engine.pool is not pool
    monkeypatch.setenv("DEMO_ORDER_POOL_SIZE", "0")
    async with order_database() as control:
        assert control is not None
        assert isinstance(control.pool, NullPool)


def test_procrastinate_reconciles_integer_ids_and_terminal_events() -> None:
    row = trial()
    row["engine"] = "procrastinate"
    row["requests"][0]["run_id"] = "17"
    row["runs"][0].update(run_id="17", state="succeeded")
    assert observations([row])["completed"] == 1
    row["runs"][0]["run_id"] = "18"
    with pytest.raises(ValueError, match="IDs"):
        observations([row])
    row["runs"][0].update(run_id="17", started=None)
    with pytest.raises(ValueError, match="terminal"):
        observations([row])
