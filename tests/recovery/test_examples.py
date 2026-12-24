# SPDX-FileCopyrightText: Queuecumber contributors

"""Public examples must work with just the SDK and the worker catalog."""

import os
import subprocess
import sys
from collections import Counter
from itertools import combinations
from pathlib import Path
from unittest.mock import Mock

import pytest

from examples.benchmark.memory import (
    parse_mem_bytes,
    process_tree_rss_bytes,
    sample_engine,
    summarize_memory,
)
from examples.benchmark.orders.stats import summarize as summarize_orders
from examples.benchmark.run import _build_config, _render_report, load_guard
from examples.benchmark.stats import summarize
from examples.hello.basic import label
from examples.workloads.cpu_bound import best_fit, optimize
from examples.workloads.io_bound import read_stock
from queuecumber import activate
from queuecumber._runtime.registry import load_app


async def test_basic_replay() -> None:
    assert await activate(label, "BOX-17", [], "demo") == {"success": "READY / BOX-17"}


@pytest.mark.parametrize(
    "target",
    ["examples.catalog:app", "examples.labels:app", "release"],
)
def test_ac201_worker_catalog_defers_application_drivers(target: str) -> None:
    root = Path(__file__).resolve().parents[2]
    subprocess.run(  # noqa: S603 - Targets are fixed local examples.
        [
            sys.executable,
            "-c",
            (
                "import sys; from queuecumber._runtime.registry import load_app; "
                "load_app(sys.argv[1]); "
                "assert not {'sqlalchemy', 'psycopg', 'prefect', 'procrastinate'} "
                ".intersection(sys.modules)"
            ),
            target,
        ],
        cwd=root,
        env={**os.environ, "PYTHONPATH": str(root / "python")},
        check=True,
        timeout=10,
    )


def test_examples_catalog() -> None:
    worker = load_app("examples.catalog:app")
    assert set(worker.handlers) >= {
        "demo.approve.v1",
        "demo.resize-volume.v1",
        "demo.retry.v1",
        "demo.order.v1",
        "demo.shipment.v1",
        "mill.read.v1",
        "mill.backlog.v1",
        "mill.optimize.v1",
        "mill.plan.v1",
        "mill.propose.v1",
    }
    assert (
        load_app("snapshot").handlers["cloud.prepare_snapshot.v1"].input.__module__
        == "examples.snapshot"
    )


def test_latency_summary() -> None:
    rows = [
        {"start_ms": i, "work_ms": 10, "finish_ms": i + 10, "http_ms": i + 20}
        for i in range(1, 101)
    ]
    assert summarize(rows, 2)["finish_ms"] == {"p50": 60, "p95": 105, "p99": 109}
    assert summarize(rows, 2)["throughput"] == 50


def test_cut_plan_uses_each_piece_once() -> None:
    assert read_stock.definition["pool"] == "async_io"
    assert optimize.definition["pool"] == "isolated"
    assert best_fit([8, 6, 4], 10) == [6, 4]
    assert best_fit([4], 8) == [4]
    assert best_fit([4, 4], 8) == [4, 4]
    assert best_fit([12], 10) == []
    with pytest.raises(
        ValueError,
        match="Expected up to 100 positive lengths and one bar",
    ):
        best_fit([-1], 10)


def test_cut_plan_matches_exhaustive_search() -> None:
    lengths = [2, 2, 5, 6, 8, 11]
    possible = {
        sum(batch)
        for size in range(len(lengths) + 1)
        for batch in combinations(lengths, size)
    }
    for capacity in range(1, sum(lengths) + 2):
        cuts = best_fit(lengths, capacity)
        assert Counter(cuts) <= Counter(lengths)
        assert sum(cuts) == max(total for total in possible if total <= capacity)


def test_order_benchmark_reconciles_results() -> None:
    row = {
        "id": "a",
        "units": 3,
        "status": "quoted",
        "calls": 1,
        "cents": 475,
        "created": 1.5,
        "finished": 2,
        "carrier_ms": 105,
        "worker_pid": 7,
    }
    data = {
        "engine": "prefect",
        "batch": 1,
        "count": 1,
        "delay_ms": 100,
        "start": 1,
        "requests": [
            {"run_id": "r", "orders": [{"id": "a", "units": 3}], "http_ms": 10},
        ],
        "orders": [row],
        "samples": [
            {
                "time": 1,
                "stats": {
                    "a": {"cpu_ns": 0, "memory": 2**20},
                    "b": {"cpu_ns": 0, "memory": 2**20},
                },
            },
            {
                "time": 2,
                "stats": {
                    "a": {"cpu_ns": 1000000, "memory": 2**21},
                    "b": {"cpu_ns": 1000000, "memory": 0},
                },
            },
        ],
    }
    result = summarize_orders(data)
    assert result["resources"]["peak_mib"] == 2
    assert result["resources"]["cpu_ms_per_order"] == 2
    assert result["orders_s"] == 1
    assert result["commit_ms"]["p95"] == 500
    for changes in (
        {"calls": 2},
        {"status": "pending"},
        {"cents": 0},
        {"worker_pid": 1},
    ):
        with pytest.raises(
            ValueError,
            match=r"Incorrect carrier result|Expected one flow subprocess",
        ):
            summarize_orders({**data, "orders": [{**row, **changes}]})
    with pytest.raises(ValueError, match="Missing or duplicate orders or runs"):
        summarize_orders({**data, "orders": []})


def test_memory_helpers() -> None:
    assert parse_mem_bytes("29.71MB / 32.7GB") == 29_710_000
    assert parse_mem_bytes("256MiB / 8GiB") == 256 * 1024 * 1024
    assert parse_mem_bytes("614.4kB / 1GB") == 614_400
    assert parse_mem_bytes("512B / 1GiB") == 512
    summary = summarize_memory(
        [
            {"api": 100 * 1024 * 1024, "worker": 200 * 1024 * 1024},
            {
                "api": 110 * 1024 * 1024,
                "worker": 180 * 1024 * 1024,
                "journal": 50 * 1024 * 1024,
            },
        ],
    )
    assert summary["samples"] == 2
    assert summary["engine_peak_mib"] == 230.0
    assert summary["total_peak_mib"] == 340.0
    assert summary["api_peak_mib"] == 110.0
    assert summary["components_peak_mib"] == {
        "api": 110.0,
        "journal": 50.0,
        "worker": 200.0,
    }


def test_process_tree_without_proc(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr("examples.benchmark.memory._PROC", Path("/nonexistent-proc"))
    ps = Mock(return_value="1 0 10\n2 1 20\n3 2 30\n4 0 40\n")
    monkeypatch.setattr("subprocess.check_output", ps)
    assert process_tree_rss_bytes(1) == 60 * 1024
    assert process_tree_rss_bytes(5) is None
    ps.side_effect = FileNotFoundError
    assert process_tree_rss_bytes(1) is None


def test_memory_unavailable() -> None:
    summary = summarize_memory([{"api": 0, "worker": None, "journal": 1024**2}])
    assert summary["engine_peak_mib"] is None
    assert summary["total_peak_mib"] is None
    assert summary["api_peak_mib"] == 0
    assert summary["components_peak_mib"] == {"api": 0, "worker": None, "journal": 1}
    assert summarize_memory([{}])["api_peak_mib"] is None
    assert summarize_memory([]) == {
        "samples": 0,
        "engine_peak_mib": None,
        "total_peak_mib": None,
        "api_peak_mib": None,
        "components_peak_mib": {},
    }


def test_benchmark_config_omits_assumed_polling(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setattr("examples.benchmark.run.version", Mock(return_value="test"))
    monkeypatch.setattr(
        "examples.benchmark.run.revision",
        Mock(return_value=(None, None)),
    )
    config = _build_config(
        Mock(),
        ["queuecumber", "prefect"],
        {"fsync_canary_ms": 1.0},
        (0, 0, "15"),
        {},
    )
    assert config["result_poll_ms"] == {"prefect": 50}


def test_benchmark_report_wait_modes() -> None:
    config = dict.fromkeys(
        ["count", "repeats", "concurrency", "delay_ms", "sustained_seconds"],
        1,
    )
    report = _render_report(
        {},
        {},
        {},
        {**config, "queuecumber_wait_modes": ["LISTEN", "polling"]},
        0,
    )
    assert "LISTEN, polling" in report
    assert "unavailable" in report
    assert "fsync checks were incomplete" in report
    config["sustained_seconds"] = 0
    assert "sustained load was disabled" in _render_report({}, {}, {}, config, 0)


def test_journal_mount_inside_vm(tmp_path: Path) -> None:
    settings = Mock(canary_dir=str(tmp_path / "vm-volume"), allow_loaded=False)
    with pytest.raises(RuntimeError, match="Journal volume unavailable"):
        load_guard(tmp_path, settings)
    settings.allow_loaded = True
    assert load_guard(tmp_path, settings)["fsync_canary_ms"] is None


def test_live_process_tree() -> None:
    rss = process_tree_rss_bytes(os.getpid())
    if rss is None:
        pytest.skip("Host process statistics unavailable")
    assert rss > 0


def test_proc_tree(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    for pid in (1, 2, 3):
        entry = tmp_path / str(pid)
        entry.mkdir()
        (entry / "stat").write_text(f"{pid} (test) R {pid - 1}")
        (entry / "status").write_text("VmRSS: 3 kB\nVmSwap: 1 kB\n")
    monkeypatch.setattr("examples.benchmark.memory._PROC", tmp_path)
    assert process_tree_rss_bytes(2) == 8 * 1024
    (tmp_path / "3" / "status").write_text("VmRSS: 3 kB\n")
    assert process_tree_rss_bytes(2) is None


def test_missing_memory_target(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr(
        "examples.benchmark.memory.container_mem_bytes",
        Mock(return_value={"journal": 0}),
    )
    sample = sample_engine("queuecumber", containers={"journal": "db"}, pids={})
    assert sample == {"api": None, "journal": 0, "worker": None}
    assert summarize_memory([sample])["engine_peak_mib"] is None


def test_container_swap_availability(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    swap = tmp_path / "memory.swap.current"
    monkeypatch.setattr("examples.benchmark.memory._SWAP_PATHS", {"a": swap, "b": None})
    monkeypatch.setattr(
        "subprocess.check_output",
        Mock(return_value="a\t1MiB\nb\t2MiB\n"),
    )
    containers = {"worker": "a", "journal": "b"}
    sample = sample_engine("queuecumber", containers=containers, pids={})
    assert sample == {"worker": None, "journal": None, "api": None}
    swap.write_text("0")
    sample = sample_engine("queuecumber", containers=containers, pids={})
    assert sample["worker"] == 1024**2
    assert summarize_memory([sample])["engine_peak_mib"] is None


def test_container_swap_inside_vm(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr("examples.benchmark.memory._PROC", Path("/nonexistent-proc"))
    stats = "a\t1MiB\nb\t2MiB\n"
    command = Mock(side_effect=[stats, b"0\n", b"4096\n", stats, OSError(), b"0\n"])
    monkeypatch.setattr("subprocess.check_output", command)
    containers = {"worker": "a", "journal": "b"}
    sample = sample_engine("queuecumber", containers=containers, pids={})
    assert sample == {"worker": 1024**2, "journal": 2 * 1024**2 + 4096, "api": None}
    sample = sample_engine("queuecumber", containers=containers, pids={})
    assert sample == {"worker": None, "journal": 2 * 1024**2, "api": None}


@pytest.mark.parametrize("gone", [FileNotFoundError, ProcessLookupError])
def test_proc_tree_loses_descendant(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    gone: type[OSError],
) -> None:
    monkeypatch.setattr("examples.benchmark.memory._PROC", tmp_path)
    for pid in (1, 2, 3):
        folder = tmp_path / str(pid)
        folder.mkdir()
        (folder / "stat").write_text(f"{pid} (child) R {pid - 1}")
        (folder / "status").write_text("VmRSS: 4 kB\nVmSwap: 1 kB\n")
    child = tmp_path / "2" / "status"
    child.write_text("State:\tZ (zombie)\n")
    assert process_tree_rss_bytes(1) == 10 * 1024
    assert process_tree_rss_bytes(2) is None
    read = Path.read_text

    def disappearing(path: Path) -> str:
        if path == child:
            raise gone
        return read(path)

    monkeypatch.setattr(Path, "read_text", disappearing)
    assert process_tree_rss_bytes(1) == 10 * 1024
    assert process_tree_rss_bytes(2) is None
