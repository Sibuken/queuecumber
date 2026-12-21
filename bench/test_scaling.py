# SPDX-FileCopyrightText: Queuecumber contributors

"""Unit and opt-in integration tests for the multi-core scaling harness."""

import os
from typing import TYPE_CHECKING
from uuid import uuid4

import pytest

from bench.scaling import (
    BurstSpec,
    ScalingLab,
    WorkloadSpec,
    aggregate_memory,
    build_cpu_job,
    compose_override_args,
    distribution_fairness,
    latency_summary,
    parse_cgroup_memory,
    parse_docker_ncpu,
    parse_proc_status_memory,
    parse_topology,
    pid_balance,
    scaling_metrics,
    verify_cpu_outputs,
    verify_parallelism,
)
from examples.lab.scaling import CALIBRATION_LENGTHS, CpuJob, run_cpu_job
from examples.workloads.cpu_bound import BAR_MM

if TYPE_CHECKING:
    from pathlib import Path


def test_parse_proc_status_memory_sums_rss_and_swap() -> None:
    status = "Name:\tpython\nVmRSS:\t   40960 kB\nVmSwap:\t    8192 kB\n"
    assert parse_proc_status_memory(status) == {
        "rss_kib": 40960,
        "swap_kib": 8192,
        "total_kib": 49152,
    }
    assert parse_proc_status_memory("Name:\tzombie\n") == {
        "rss_kib": 0,
        "swap_kib": 0,
        "total_kib": 0,
    }


def test_parse_cgroup_memory_handles_missing_and_max() -> None:
    assert parse_cgroup_memory("1048576\n", "262144\n") == {
        "current_bytes": 1048576,
        "swap_bytes": 262144,
        "total_bytes": 1310720,
    }
    assert parse_cgroup_memory("1024", "max") == {
        "current_bytes": 1024,
        "swap_bytes": 0,
        "total_bytes": 1024,
    }
    assert parse_cgroup_memory(None, None) == {
        "current_bytes": 0,
        "swap_bytes": 0,
        "total_bytes": 0,
    }


def test_aggregate_memory_combines_processes_and_cgroup() -> None:
    p1 = "VmRSS:\t1000 kB\nVmSwap:\t200 kB\n"
    p2 = "VmRSS:\t3000 kB\n"
    result = aggregate_memory([p1, p2], "5000000", "500000")
    assert result["rss_kib"] == 4000
    assert result["swap_kib"] == 200
    assert result["total_kib"] == 4200
    assert result["cgroup_current_bytes"] == 5000000
    assert result["cgroup_swap_bytes"] == 500000
    assert result["cgroup_total_bytes"] == 5500000


def test_scaling_metrics_speedup_and_efficiency() -> None:
    assert scaling_metrics(10.0, 36.0, 4) == {"speedup": 3.6, "efficiency": 0.9}
    with pytest.raises(ValueError, match="positive"):
        scaling_metrics(0.0, 10.0, 4)
    with pytest.raises(ValueError, match="positive"):
        scaling_metrics(10.0, 10.0, 0)


def test_pid_balance_and_distribution_fairness() -> None:
    assert pid_balance({"100": 4, "101": 4, "102": 4, "103": 4}) == {
        "distinct_pids": 4,
        "min": 4,
        "max": 4,
        "total": 16,
        "min_max_ratio": 1.0,
    }
    assert pid_balance({"100": 2, "101": 8}) == {
        "distinct_pids": 2,
        "min": 2,
        "max": 8,
        "total": 10,
        "min_max_ratio": 0.25,
    }
    assert pid_balance({})["distinct_pids"] == 0

    balanced = distribution_fairness([10, 10, 10, 10])
    assert balanced["jain"] == 1.0
    assert balanced["cv"] == 0.0
    assert balanced["min_max_ratio"] == 1.0

    skewed = distribution_fairness([0, 0, 0, 40])
    assert skewed["jain"] == 0.25
    assert skewed["min_max_ratio"] == 0.0

    assert distribution_fairness([])["replicas"] == 0
    with pytest.raises(ValueError, match="non-negative"):
        distribution_fairness([1, -2])


def test_latency_summary() -> None:
    assert latency_summary([]) == {}
    summary = latency_summary([10.0, 20.0, 30.0, 40.0])
    assert summary["min"] == 10.0
    assert summary["max"] == 40.0
    assert summary["mean"] == 25.0
    assert summary["p50"] == 20.0
    assert summary["p95"] == 40.0
    assert summary["p99"] == 40.0


def test_parse_docker_ncpu_handles_podman_errors() -> None:
    assert parse_docker_ncpu("16 32000000000 27.1.0") == 16
    assert parse_docker_ncpu('{"NCPU": 8}') == 8
    assert parse_docker_ncpu('{"host": {"cpus": 12}}') == 12
    expected_fallback = os.cpu_count() or 1
    err = "Error: template: info:1:2: can't evaluate field NCPU"
    assert parse_docker_ncpu(err) == expected_fallback
    assert parse_docker_ncpu("") == expected_fallback


def test_compose_override_args(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.delenv("BENCH_COMPOSE_OVERRIDE", raising=False)
    assert compose_override_args() == []
    override = tmp_path / "override.yaml"
    override.write_text("services: {}\n")
    monkeypatch.setenv("BENCH_COMPOSE_OVERRIDE", str(override))
    assert compose_override_args() == ["-f", str(override.resolve())]
    with pytest.raises(FileNotFoundError, match="does not exist"):
        compose_override_args(str(tmp_path / "missing.yaml"))


def test_parse_topology() -> None:
    assert parse_topology("1x8") == (1, 8)
    assert parse_topology("4X2") == (4, 2)
    with pytest.raises(ValueError, match="Invalid topology"):
        parse_topology("8")
    with pytest.raises(ValueError, match="bounds"):
        parse_topology("0x4")


def test_cpu_workload_determinism_and_verification() -> None:
    job = CpuJob(lengths=CALIBRATION_LENGTHS, capacity=BAR_MM, repeats=1)
    first = run_cpu_job(job)
    second = run_cpu_job(job)
    assert first.cuts == second.cuts
    assert first.total == sum(first.cuts) == second.total

    built_job, cuts, total = build_cpu_job(target_ms=10.0, repeats=1)
    assert built_job.repeats == 1
    assert cuts == first.cuts
    assert total == first.total

    rows = [
        (
            f"run-{i}",
            "SUCCEEDED",
            1,
            {"cuts": cuts, "total": total, "pid": 100 + (i % 4), "exec_ms": 25.0},
        )
        for i in range(8)
    ]
    checked = verify_cpu_outputs(rows, 8, cuts, total)
    assert checked["pid_balance"] == {
        "distinct_pids": 4,
        "min": 2,
        "max": 2,
        "total": 8,
        "min_max_ratio": 1.0,
    }
    assert checked["sum_exec_ms"] == 200.0

    with pytest.raises(ValueError, match="Duplicate"):
        verify_cpu_outputs([rows[0], rows[0]], 2, cuts, total)
    with pytest.raises(ValueError, match="Output mismatch"):
        verify_cpu_outputs(
            [
                (
                    "bad",
                    "SUCCEEDED",
                    1,
                    {"cuts": [1], "total": 1, "pid": 1, "exec_ms": 1},
                ),
            ],
            1,
            cuts,
            total,
        )
    with pytest.raises(ValueError, match="Invalid terminal state"):
        verify_cpu_outputs(
            [
                (
                    "dup",
                    "SUCCEEDED",
                    2,
                    {"cuts": cuts, "total": total, "pid": 1, "exec_ms": 1},
                ),
            ],
            1,
            cuts,
            total,
        )


def test_verify_parallelism() -> None:
    good = verify_parallelism(400.0, 1600.0, 4, min_pids=4, max_ratio=0.45)
    assert good["ok"] is True
    assert good["ratio"] == 0.25
    slow = verify_parallelism(900.0, 1600.0, 4, min_pids=4, max_ratio=0.45)
    assert slow["ok"] is False
    serial = verify_parallelism(400.0, 1600.0, 1, min_pids=4, max_ratio=0.45)
    assert serial["ok"] is False


@pytest.mark.skipif(
    os.environ.get("QC_SCALING_INTEGRATION") != "1",
    reason="Set QC_SCALING_INTEGRATION=1 to run live 4-core container scaling test",
)
def test_live_four_core_parallel_scaling(tmp_path: Path) -> None:
    job, expected_cuts, expected_total = build_cpu_job(target_ms=100.0)
    pools = {"workflow": 4, "async_io": 1, "isolated": 4}
    report_dir = tmp_path / f"qc-scale-int-{uuid4().hex[:8]}"
    with ScalingLab(report_dir=report_dir) as lab:
        workers = lab.start_workers(replicas=1, pools=pools)
        row = lab.run_cpu_burst(
            BurstSpec(
                tenant="int-4core",
                workers=workers,
                pools=pools,
                workload=WorkloadSpec(job, expected_cuts, expected_total),
                count=16,
                window=8,
                warmup=4,
            ),
        )
        check = verify_parallelism(
            row["wall_seconds"] * 1000.0,
            row["sum_exec_ms"],
            row["pid_balance"]["distinct_pids"],
            min_pids=4,
            max_ratio=0.45,
        )
        assert check["ok"], check
        assert lab.one("select count(*) from attempts where state <> 'DONE'") == 0
        assert lab.one("select count(*) from runs where closed_at is null") == 0
        # Graceful drain before ScalingLab exits.
        lab.remove("a")
        assert lab.one("select count(*) from attempts where state <> 'DONE'") == 0
