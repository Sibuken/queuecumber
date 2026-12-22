# SPDX-FileCopyrightText: Queuecumber contributors

"""Unit and opt-in integration tests for the multi-core scaling harness."""

import json
import os
from threading import Event
from typing import TYPE_CHECKING
from unittest.mock import MagicMock, Mock
from uuid import uuid4

import pytest

from bench import scaling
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
        "rss_kib": None,
        "swap_kib": None,
        "total_kib": None,
    }


def test_parse_cgroup_memory_handles_missing_and_max() -> None:
    assert parse_cgroup_memory("1048576\n", "262144\n") == {
        "current_bytes": 1048576,
        "swap_bytes": 262144,
        "total_bytes": 1310720,
    }
    assert parse_cgroup_memory("1024", "max") == {
        "current_bytes": 1024,
        "swap_bytes": None,
        "total_bytes": None,
    }
    assert parse_cgroup_memory(None, None) == {
        "current_bytes": None,
        "swap_bytes": None,
        "total_bytes": None,
    }


def test_aggregate_memory_combines_processes_and_cgroup() -> None:
    p1 = "VmRSS:\t1000 kB\nVmSwap:\t200 kB\n"
    p2 = "VmRSS:\t3000 kB\nVmSwap:\t0 kB\n"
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
    assert first.cpu_ms > 0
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
    assert checked["sum_cpu_ms"] is None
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


@pytest.mark.parametrize(("cpu_ms", "expected"), [(100, False), (400, True)])
def test_verify_parallelism(cpu_ms: int, *, expected: bool) -> None:
    rows = [
        (
            str(i),
            "SUCCEEDED",
            1,
            {"cuts": [], "total": 0, "pid": i, "exec_ms": 400, "cpu_ms": cpu_ms},
        )
        for i in range(4)
    ]
    result = verify_cpu_outputs(rows, 4, [], 0)
    assert result["sum_exec_ms"] == 1600
    check = verify_parallelism(
        400,
        1600,
        4,
        min_pids=4,
        sum_cpu_ms=result["sum_cpu_ms"],
    )
    assert check["ok"] is expected
    assert check["ratio"] == 100 / cpu_ms
    assert not verify_parallelism(400, 1600, 1, min_pids=4, sum_cpu_ms=1600)["ok"]
    assert not verify_parallelism(400, 1600, 4, min_pids=4)["ok"]


@pytest.mark.parametrize("swap", [0, None])
def test_peak_memory_tracks_transient_spike(
    monkeypatch: pytest.MonkeyPatch,
    swap: int | None,
) -> None:
    lab = object.__new__(ScalingLab)
    done = Event()
    values = iter([100, 500, 150])

    def sample(_workers: list[str]) -> dict[str, int | None]:
        value = next(values, 150)
        if value == 150:
            done.set()
        return {
            "rss_kib": value,
            "swap_kib": swap,
            "total_kib": value if swap is not None else None,
        }

    monkeypatch.setattr(lab, "memory_sample", sample)
    with lab.track_memory(["worker"]) as peak:
        assert done.wait(timeout=2)
    assert peak["rss_kib"] == 500
    assert peak["total_kib"] == (500 if swap is not None else None)
    assert peak["samples"] >= 3


def test_peak_memory_labels() -> None:
    assert scaling.format_peak_memory({"total_kib": 42}) == "ram=42KiB"
    peak = {"total_kib": None, "rss_kib": 0}
    assert scaling.format_peak_memory(peak) == "rss=0KiB"
    assert scaling.format_peak_memory({"total_kib": None}) == "ram=unavailable"


def test_worker_measurements(monkeypatch: pytest.MonkeyPatch) -> None:
    lab = object.__new__(ScalingLab)
    snapshot = (
        "/proc/2/status:VmRSS: 100 kB\n"
        "/proc/2/status:VmSwap: 0 kB\n"
        "/sys/fs/cgroup/memory.current:123456\n"
        "/sys/fs/cgroup/memory.swap.current:0"
    )
    monkeypatch.setattr(lab, "cmd", Mock(return_value=snapshot))
    memory = lab.memory_sample(["worker1", "worker2"])
    assert memory["total_kib"] == 200
    assert memory["cgroup_total_bytes"] == 246912
    monkeypatch.setattr(lab, "cmd", Mock(return_value="usage_usec 5000\nuser_usec 100"))
    assert lab.worker_cpu_usec(["worker1", "worker2"]) == 10000
    assert scaling.cpu_delta_ms(5000, 10000) == 5
    assert scaling.cpu_delta_ms(5000, 1000) is None


def test_missing_worker_metrics(monkeypatch: pytest.MonkeyPatch) -> None:
    lab = object.__new__(ScalingLab)
    monkeypatch.setattr(lab, "cmd", Mock(return_value="unavailable"))
    assert lab.memory_sample(["worker"])["total_kib"] is None
    assert lab.worker_cpu_usec(["worker"]) is None


def test_vertical_baseline_and_spread() -> None:
    rows = [
        {"isolated_slots": n, "runs_s": rate} for n, rate in [(4, 30), (1, 8), (1, 12)]
    ]
    scaling.summarize_vertical(rows)
    assert rows[0]["speedup"] == 3
    assert rows[1]["runs_s_spread"] == {"min": 8, "median": 10, "max": 12}
    missing = [{"isolated_slots": 4, "runs_s": 30}]
    scaling.summarize_vertical(missing)
    assert missing[0]["speedup"] is None


@pytest.mark.parametrize("first_slots", [1, 4])
def test_vertical_keeps_completed_trial_on_failure(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    first_slots: int,
) -> None:
    factory = MagicMock()
    lab = factory.return_value.__enter__.return_value
    lab.path = tmp_path
    lab.host_info.return_value = {}
    lab.run_cpu_burst.side_effect = [
        {"runs_s": 20},
        RuntimeError("second trial failed"),
    ]
    monkeypatch.setattr(scaling, "ScalingLab", factory)
    ctx = scaling.ScenarioContext("test", Mock(), tmp_path)
    spec = scaling.VerticalSpec([first_slots, 2], ["auto"], 1, 1, use_cpu_limit=False)
    with pytest.raises(RuntimeError, match="second trial failed"):
        scaling.run_vertical_scenario(ctx, spec)
    saved = json.loads((tmp_path / "scaling.jsonl").read_text())
    assert saved["isolated_slots"] == first_slots
    assert saved["speedup"] == (1 if first_slots == 1 else None)


@pytest.mark.skipif(
    os.environ.get("QC_SCALING_INTEGRATION") != "1",
    reason="Set QC_SCALING_INTEGRATION=1 to run live 4-core container scaling test",
)
@pytest.mark.parametrize("cpus", [1, 4])
def test_live_four_core_parallel_scaling(tmp_path: Path, cpus: int) -> None:
    job, expected_cuts, expected_total = build_cpu_job(target_ms=100.0)
    pools = {"workflow": 4, "async_io": 1, "isolated": 4}
    report_dir = tmp_path / f"qc-scale-int-{uuid4().hex[:8]}"
    with ScalingLab(report_dir=report_dir) as lab:
        workers = lab.start_workers(replicas=1, pools=pools, cpus=cpus)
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
            sum_cpu_ms=row["sum_cpu_ms"],
            max_ratio=0.45,
        )
        assert row["pid_balance"]["distinct_pids"] == 4
        assert row["worker_cpu_ms"] is not None
        assert row["worker_cpu_ms"] > 0
        assert row["peak_memory"]["total_kib"] is not None
        assert row["peak_memory"]["total_kib"] > 0
        assert check["ok"] is (cpus == 4), check
        assert lab.one("select count(*) from attempts where state <> 'DONE'") == 0
        assert lab.one("select count(*) from runs where closed_at is null") == 0
        # Graceful drain before ScalingLab exits.
        lab.remove("a")
        assert lab.one("select count(*) from attempts where state <> 'DONE'") == 0


def test_cpu_clock_is_per_thread(monkeypatch: pytest.MonkeyPatch) -> None:
    clock = Mock(side_effect=[1_000_000, 3_000_000])
    monkeypatch.setattr("examples.lab.scaling.time.thread_time_ns", clock)
    job = CpuJob(lengths=CALIBRATION_LENGTHS, capacity=BAR_MM, repeats=1)
    assert run_cpu_job(job).cpu_ms == 2


def test_initial_memory_sample(monkeypatch: pytest.MonkeyPatch) -> None:
    lab = object.__new__(ScalingLab)
    sample = {"rss_kib": 7, "total_kib": None, "swap_kib": None, "workers": {}}
    monkeypatch.setattr(lab, "memory_sample", Mock(return_value=sample))
    with lab.track_memory(["worker"]) as peak:
        assert peak == {**sample, "samples": 1}


def test_mixed_short_cpu_batch() -> None:
    rows = [
        ("mix-cpu", "SUCCEEDED", 1.0, 2.0),
        ("mix-io", "SUCCEEDED", 1.25, 1.5),
        ("mix-io", "SUCCEEDED", 1.5, 2.25),
        ("mix-io", "SUCCEEDED", 2.0, 4.0),
    ]
    report = scaling.mixed_metrics(rows, 1, 3)
    assert report["cpu_runs_s"] == 1
    assert report["cpu_window_s"] == 1
    assert report["io_by_cpu_window"]["during"]["latency_ms"]["p95"] == 250
    assert report["io_by_cpu_window"]["crossing"]["latency_ms"]["p95"] == 750
    assert report["io_by_cpu_window"]["after"]["latency_ms"]["p95"] == 2000
    assert report["io_by_cpu_window"]["during"]["runs"] == 1
    with pytest.raises(ValueError, match="mixed"):
        scaling.mixed_metrics(rows[:-1], 1, 3)


def test_temporal_snapshots_are_not_a_stack_peak() -> None:
    report = scaling.temporal_snapshot(
        {"worker_memory": {"total_kib": 100}},
        {"total_kib": 200},
        {"total_kib": 300},
    )
    assert "total_stack_kib" not in report
    assert "after batch" in report["memory_scope"]["worker_memory"]
    assert "after runner exit" in report["memory_scope"]["server_memory"]
    assert "after runner exit" in report["memory_scope"]["db_memory"]


@pytest.mark.skipif(
    os.environ.get("QC_SCALING_INTEGRATION") != "1",
    reason="Requires an isolated PostgreSQL and worker stack",
)
def test_live_mixed_short_cpu_batch(tmp_path: Path) -> None:
    job, cuts, total = build_cpu_job(target_ms=10.0)
    image = f"qc-mixed-{uuid4().hex[:10]}:runtime"
    scaling.build_runtime_image(image)
    try:
        row = scaling.run_mixed_scenario(
            scaling.ScenarioContext(image, WorkloadSpec(job, cuts, total), tmp_path),
            isolated_slots=1,
            cpu_count=1,
            io_count=20,
            io_delay_ms=50,
        )
    finally:
        scaling.remove_image(image)
    groups = row["io_by_cpu_window"]
    assert groups["after"]["runs"] > 0
    assert sum(group["runs"] for group in groups.values()) == 20
    assert row["cpu_window_s"] < row["io_window_s"]
    assert row["heartbeats_healthy"]
