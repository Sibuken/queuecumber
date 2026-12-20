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
