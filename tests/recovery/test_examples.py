# SPDX-FileCopyrightText: Queuecumber contributors

"""Public examples must work with just the SDK and the worker catalog."""

import os
from collections import Counter
from itertools import combinations

import pytest

from examples.benchmark.memory import (
    parse_mem_bytes,
    process_tree_rss_bytes,
    summarize_memory,
)
from examples.benchmark.orders.stats import summarize as summarize_orders
from examples.benchmark.stats import summarize
from examples.hello.basic import label
from examples.workloads.cpu_bound import best_fit, optimize
from examples.workloads.io_bound import read_stock
from queuecumber import activate
from queuecumber._runtime.registry import load_app


async def test_basic_replay() -> None:
    assert await activate(label, "BOX-17", [], "demo") == {"success": "READY / BOX-17"}


def test_examples_catalog() -> None:
    worker = load_app("examples.catalog:app")
    assert set(worker.handlers) >= {
        "demo.approve.v1",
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
    assert process_tree_rss_bytes(os.getpid()) > 0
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
