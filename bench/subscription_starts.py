# SPDX-FileCopyrightText: Queuecumber contributors

"""Measure a start behind a delayed signal and a burst on a single AMQP channel."""

from __future__ import annotations

import json
import sys
import time
from pathlib import Path
from tempfile import TemporaryDirectory
from typing import TYPE_CHECKING

from bench.subscriptions import percentiles, sql, wal
from tests.subscriptions.lab import (
    BIN,
    add,
    brokers,
    channel,
    command,
    config,
    connect,
    database,
    manifest,
    prepare,
    process,
    publish,
    queue_count,
    status,
    wait_for,
    worker_env,
)

if TYPE_CHECKING:
    import pika
    import psycopg

PAIRS = 20
BURST = 1000
DELAY_MS = 500
DEAD = "resource.events.dead"


def until_committed(db: psycopg.Connection, expected: int) -> float:
    """Observe visibility from a separate session, with bounded polling."""
    deadline = time.monotonic() + 30
    while time.monotonic() < deadline:
        if sql(db, "select count(*) from runs") == expected:
            return time.monotonic()
        time.sleep(0.001)
    raise TimeoutError


def measure(db: psycopg.Connection, ch: pika.channel.Channel, width: int) -> dict:
    """Keep publish, commit visibility and workflow completion distinct."""
    before = sql(db, "select count(*) from runs")
    dead = queue_count(ch, DEAD)
    samples = []
    for i in range(PAIRS + 1):
        key = f"{width}-pair-{i}"
        publish(ch, {"kind": "notify", "id": key})
        begin = time.monotonic()
        publish(ch, {"kind": "scale", "id": key, "value": 1.0})
        finish = until_committed(db, before + i + 1)
        if i:
            samples.append(round(1000 * (finish - begin), 3))
        wait_for(lambda i=i: queue_count(ch, DEAD) == dead + i + 1)

    # No per-message publisher confirmation in the burst. Verify every committed input.
    publisher = ch.connection.channel()
    offset = width * BURST
    start_wal = wal(db)
    begin = time.monotonic()
    for i in range(BURST):
        publish(
            publisher,
            {"kind": "scale", "id": f"{width}-{i}", "value": offset + i + 1.0},
        )
    total = before + PAIRS + 1 + BURST
    seconds = until_committed(db, total) - begin
    written = wal(db) - start_wal
    publisher.close()
    if (
        sql(db, "select count(*) from request_keys") != total
        or sql(
            db,
            "select count(distinct input) from runs "
            "where input > to_jsonb(%s::int) and input <= to_jsonb(%s::int)",
            offset,
            offset + BURST,
        )
        != BURST
        or queue_count(ch, DEAD) != dead + PAIRS + 1
        or status(db, "east")["reconnects"]
    ):
        msg = "unexpected delivery or lost event"
        raise RuntimeError(msg)
    return {
        "concurrency": width,
        "wait_ms": DELAY_MS,
        "follower_ms": percentiles(samples),
        "samples_ms": samples,
        "starts": BURST,
        "starts_per_second": round(BURST / seconds, 1),
        "wal_bytes_per_start": round(written / BURST, 1),
    }


def main() -> None:
    """Start an isolated lab and print one JSON record per configuration."""
    with (
        TemporaryDirectory() as tmp,
        database(migrate=False) as env,
        connect(env) as db,
        brokers(env, path := Path(tmp)) as nodes,
    ):
        env["QUEUECUMBER_APP"] = "parallel_imports:app"
        command(BIN, "db", "migrate", env=env)
        plans = manifest(env)["subscriptions"]
        entry = prepare(env, nodes, path)[0] | {
            "wait_ms": DELAY_MS,
            "targets": ["guarded"],
            "start_targets": ["guarded", "numbers"],
        }
        runtime = worker_env(env, path, [entry])
        ch = channel(env, nodes["east"][0])
        for plan in sorted(plans, key=lambda p: p.get("concurrency", 1)):
            width = plan.get("concurrency", 1)
            add(db, plan, "east", config=config(entry), version=plan["version"])
            with process(runtime, path / f"reader-{width}.log"):
                wait_for(lambda: status(db, "east")["state"] == "RUNNING")
                result = measure(db, ch, width)
            if queue_count(ch):
                msg = "unsettled message after drain"
                raise RuntimeError(msg)
            sys.stdout.write(json.dumps(result) + "\n")
        ch.connection.close()


if __name__ == "__main__":
    main()
