# SPDX-FileCopyrightText: Queuecumber contributors

"""Measure SDK calls against a disposable PostgreSQL 15 journal without workers."""

import asyncio
import json
from statistics import median, quantiles
from time import perf_counter_ns

from sqlalchemy.ext.asyncio import create_async_engine

from examples.lab.release import app, observe
from queuecumber import Client
from tests.release.lab import Lab

_SAMPLES = 500
_WARMUP = 25


async def measure(lab: Lab) -> None:
    """Rotate call order and verify exactly one signal per distinct event."""
    engine = create_async_engine(lab.dsn.replace("postgresql:", "postgresql+psycopg:"))
    client = Client(app, "cloud", "bench", engine)
    ids = [f"order/{i}" for i in range(_SAMPLES + _WARMUP)]
    timings: dict[str, list[float]] = {
        op: [] for op in ("direct", "routed", "retry", "lookup")
    }
    try:
        handles = await client.start_many(observe, ids, workflow_ids=ids)
        lab.db.execute("analyze runs")
        plan = lab.one(
            """explain (format json) select run_id,workflow from runs
            where namespace='cloud' and tenant='bench' and closed_at is null
            and hashtextextended(workflow_id,0)=hashtextextended(%s,0)
            and workflow_id=%s limit 2""",
            ids[0],
            ids[0],
        )
        if "open_workflow_address" not in json.dumps(plan):
            msg = "Expected an indexed lookup"
            raise AssertionError(msg)
        for i, handle in enumerate(handles):
            key = ids[i]
            order = ["direct", "routed"] if i % 2 else ["routed", "direct"]
            original = None
            for op in [*order, "retry", "lookup"]:
                start = perf_counter_ns()
                if op == "direct":
                    await client.signal(handle.run_id, "ok", signal_id="direct")
                elif op == "lookup":
                    found = await client.get_active_run(workflow_id=key)
                    if found is None or found.run_id != handle.run_id:
                        msg = "Wrong recipient"
                        raise AssertionError(msg)
                else:
                    seq = await client.signal_by_workflow_id(
                        workflow_id=key,
                        value="ok",
                        signal_id="routed",
                    )
                    if op == "retry" and seq != original:
                        msg = "Duplicate response changed"
                        raise AssertionError(msg)
                    original = seq
                if i >= _WARMUP:
                    timings[op].append((perf_counter_ns() - start) / 1e6)
        if lab.one("select count(*) from signals") != 2 * len(ids) or lab.one(
            "select count(*) from signal_receipts",
        ) != len(ids):
            msg = "Incorrect signal or receipt count"
            raise AssertionError(msg)
        stats = {
            op: {"p50_ms": median(times), "p95_ms": quantiles(times, n=100)[94]}
            for op, times in timings.items()
        }
        report = {"samples": _SAMPLES, "stats": stats, "raw_ms": timings, "plan": plan}
        (lab.path / "signals.json").write_text(json.dumps(report, indent=2))
        print(json.dumps(stats, indent=2))  # noqa: T201 - Benchmark summary.
    finally:
        await engine.dispose()


if __name__ == "__main__":
    with Lab() as journal:
        asyncio.run(measure(journal))
