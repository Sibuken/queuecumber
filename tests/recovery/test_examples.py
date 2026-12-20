"""Public examples must work with just the SDK and the worker catalog."""

from queuecumber import activate
from queuecumber.registry import load_app


async def test_basic_replay():
    from examples.hello.basic import label

    assert await activate(label, "BOX-17", [], "demo") == {"success": "READY / BOX-17"}


def test_examples_catalog():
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


def test_latency_summary():
    from examples.benchmark.stats import summarize

    rows = [
        dict(start_ms=i, work_ms=10, finish_ms=i + 10, http_ms=i + 20)
        for i in range(1, 101)
    ]
    assert summarize(rows, 2)["finish_ms"] == {"p50": 60, "p95": 105, "p99": 109}
    assert summarize(rows, 2)["throughput"] == 50


def test_cut_plan_uses_each_piece_once():
    import pytest

    from examples.workloads.cpu_bound import best_fit, optimize
    from examples.workloads.io_bound import read_stock

    assert read_stock.definition["pool"] == "async_io"
    assert optimize.definition["pool"] == "isolated"
    assert best_fit([8, 6, 4], 10) == [6, 4]
    assert best_fit([4], 8) == [4]
    assert best_fit([4, 4], 8) == [4, 4]
    assert best_fit([12], 10) == []
    with pytest.raises(ValueError):
        best_fit([-1], 10)


def test_cut_plan_matches_exhaustive_search():
    from collections import Counter
    from itertools import combinations

    from examples.workloads.cpu_bound import best_fit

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
