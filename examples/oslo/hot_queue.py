# SPDX-FileCopyrightText: Queuecumber contributors

"""Measure how waiting for a missing recipient affects the next VM on one queue."""

import argparse
import asyncio
import csv
import json
import math
from pathlib import Path
from statistics import median
from tempfile import TemporaryDirectory
from typing import TYPE_CHECKING, NamedTuple
from uuid import uuid4

from sqlalchemy import text

from examples.managed_subscriptions.lab import local_services
from examples.oslo.brokers import DLQ, Installation
from examples.oslo.demo import DemoError, attach, completed, progress, session, start
from examples.oslo.fixtures import sample
from examples.oslo.runtime import workers

if TYPE_CHECKING:
    from sqlalchemy.ext.asyncio import AsyncEngine

    from queuecumber import Client

PAIRS = 50
WARMUP = 3
BURST = 16


class Sample(NamedTuple):
    """One valid follower. Position one is the message immediately after the head."""

    wait_ms: int
    head: str
    trial: int
    position: int
    since_head_ms: float
    latency_ms: float


def notification(vm: str) -> bytes:
    """Give each creation an independent VM address and Oslo message ID."""
    notice = json.loads(sample("versioned"))
    notice["payload"]["nova_object.data"]["uuid"] = vm
    notice["message_id"] = str(uuid4())
    return json.dumps(
        {"oslo.version": "2.0", "oslo.message": json.dumps(notice)},
    ).encode()


async def probe(
    site: Installation,
    client: Client,
    engine: AsyncEngine,
    head: str,
    trial: int,
) -> list[Sample]:
    """Publish in order without waiting for any consumer between messages."""
    followers = []
    for _ in range(BURST if head == "burst" else 1):
        vm = str(uuid4())
        handle = await start(client, site, vm, "1" * 32)
        followers.append((handle, notification(vm)))
    first = sample("unrelated") if head == "ignored" else notification(str(uuid4()))
    # Both timestamps come from PostgreSQL. Release the transaction before
    # every network call, including publishing and waiting for workflow results.
    clock = text("select clock_timestamp()")
    async with engine.connect() as conn:
        before = await conn.scalar(clock)
    await asyncio.to_thread(site.publish, first)
    sent = []
    for _, body in followers:
        async with engine.connect() as conn:
            sent.append(await conn.scalar(clock))
        await asyncio.to_thread(site.publish, body)

    result = []
    for index, (handle, _) in enumerate(followers):
        await completed(handle)
        async with engine.connect() as conn:
            receipt = await conn.execute(
                text(
                    "select accepted_at from queuecumber.signal_receipts "
                    "where run_id=:run",
                ),
                {"run": handle.run_id},
            )
            accepted = receipt.scalar_one()
        result.append(
            Sample(
                site.wait_ms,
                head,
                trial,
                index + 1,
                (sent[index] - before).total_seconds() * 1000,
                (accepted - sent[index]).total_seconds() * 1000,
            ),
        )
    return result


async def measure(site: Installation) -> list[Sample]:
    """Alternate controls and missing recipients, then queue a burst behind one."""
    samples = []
    async with asyncio.timeout(300), session((site,)) as (client, engine):
        channel = await attach(client, site)
        for trial in range(1 - WARMUP, PAIRS + 1):
            for head in ("ignored", "missing"):
                pair = await probe(site, client, engine, head, trial)
                if trial > 0:
                    samples.extend(pair)
        samples.extend(await probe(site, client, engine, "burst", 1))
        await site.wait_queue(
            DLQ,
            lambda q: q.get("messages_ready") == PAIRS + WARMUP + 1,
        )
        if (
            await site.consumer(acknowledgements=3 * (PAIRS + WARMUP) + BURST)
            != channel
        ):
            message = "Reader changed during the measurement"
            raise DemoError(message)
    return samples


def profile(wait_ms: int) -> list[Sample]:
    """Only east is subscribed. Each policy starts on a fresh isolated journal."""
    with (
        local_services(Path(__file__).with_name("compose.yaml"), profile="oslo") as lab,
        TemporaryDirectory() as work,
    ):
        folder = Path(work)
        site = Installation(
            lab,
            folder,
            "east",
            "nova-east",
            "versioned_notifications.info",
            wait_ms=wait_ms,
        )
        site.provision()
        with workers(folder, lab.dsn, (site,)):
            samples = asyncio.run(measure(site))
    for head in ("ignored", "missing", "burst"):
        values = sorted(s.latency_ms for s in samples if s.head == head)
        progress(
            f"wait_ms={wait_ms} head={head} n={len(values)} "
            f"p50={median(values):.2f} ms "
            f"p95={values[math.ceil(0.95 * len(values)) - 1]:.2f} ms "
            f"max={max(values):.2f} ms",
        )
    return samples


def main() -> None:
    """Optionally retain only timings, never VM data or credentials."""
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--csv", type=Path, help="New file for per-message timings")
    args = parser.parse_args()
    if args.csv and args.csv.exists():
        parser.error("Choose an unused output path")
    try:
        samples = profile(0) + profile(1000)
        if args.csv:
            with args.csv.open("x", newline="") as stream:
                writer = csv.writer(stream, lineterminator="\n")
                writer.writerow(Sample._fields)
                writer.writerows(samples)
    except Exception as exc:  # noqa: BLE001 - Keep broker and SQL exceptions private.
        message = f"Single-queue measurement failed ({type(exc).__name__})"
        raise SystemExit(message) from None


if __name__ == "__main__":
    main()
