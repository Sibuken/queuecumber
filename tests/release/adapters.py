"""AC-702, AC-703. Only the host has access to Compose."""

import asyncio
import os
import subprocess
import sys
import time
from datetime import datetime, timedelta, timezone
from pathlib import Path

import psycopg
from sqlalchemy.ext.asyncio import AsyncSession, create_async_engine

from examples.release import app, empty
from queuecumber.client import Client
from queuecumber.outbox import enqueue, metrics, relay
from queuecumber.scheduling import schedule_definition
from queuecumber.watcher import watch
from tests.release.lab import Lab, wait
from tests.support.postgres import call as apply


async def outbox(lab):
    lab.db.execute("create database business")
    source = lab.dsn.rsplit("/", 1)[0] + "/business"
    with psycopg.connect(source) as db:
        db.execute(Path("deploy/application.sql").read_text())
        db.execute("create table orders(id int)")
    engine = create_async_engine(source.replace("postgresql:", "postgresql+psycopg:"))
    client = Client(app, "cloud", "test", engine)
    from sqlalchemy import text

    async with AsyncSession(engine) as session:
        for i in range(3):
            await session.execute(text("insert into orders values(:n)"), {"n": i})
            await enqueue(session, client, empty, str(i), key=str(i))
            if i == 2:
                await session.rollback()
            else:
                await session.commit()
    await engine.dispose()
    env = os.environ | dict(SOURCE=source, TARGET=lab.dsn)
    process = subprocess.run(
        [sys.executable, "-m", "tests.release.crash"], env=env, timeout=12
    )
    assert process.returncode == 42
    first = lab.one("select run_id from runs")
    assert first
    with psycopg.connect(source, autocommit=True) as db:
        db.execute("update qc_starts set due=now()")
        assert metrics(db)["pending"] == 2
        assert relay(db, lab.db) == 2
        assert db.execute("select count(*) from orders").fetchone() == (2,)
        assert db.execute(
            "select count(*) from qc_starts where accepted=%s", (first,)
        ).fetchone() == (1,)
        db.execute(
            "update qc_starts set accepted=null,deadline=now() where accepted=%s",
            (first,),
        )
        assert relay(db, lab.db) == 0
        assert metrics(db)["review"] == 1
    assert lab.one("select count(*) from runs") == 2
    print("AC-703 passed", flush=True)


def cold(lab):
    lab.up("a")
    lab.activate("a", 1)
    wait(lambda: lab.one("select count(*) from runs where closed_at is null") == 0)
    lab.env["QUEUECUMBER_POOLS"] = '{"async_io":0}'
    os.environ.update(lab.env)
    for reason in ("timer", "retry", "schedule", "lease"):
        if reason == "schedule":
            definition = schedule_definition(
                "cold",
                empty,
                "scheduled",
                tenant="test",
                at=datetime.now(timezone.utc) + timedelta(seconds=10),
            )
            apply(
                lab.db,
                "schedule",
                namespace="cloud",
                tenant="test",
                name="cold",
                definition=definition,
            )
        else:
            run = lab.start(reason if reason != "lease" else "recover")
            query = {
                "timer": "select count(*) from timers where run_id=%s and state='ARMED'",
                "retry": "select count(*) from steps where run_id=%s and state='RETRY_WAIT'",
                "lease": "select count(*) from attempts where run_id=%s and step_id<>'' and state='RUNNING'",
            }[reason]
            wait(lambda: lab.one(query, run))
        if reason == "lease":
            lab.compose("a", "kill")
        lab.remove("a")
        assert not lab.one("select wake_demand('default',null)")
        then = time.monotonic()
        watch(lab.db, lab.name + "a", "worker", "a", once=True, timeout=55)
        if reason == "schedule":
            run = wait(
                lambda: lab.one("select run_id from schedule_slots where name='cold'")
            )
        wait(
            lambda: (
                lab.one("select status from runs where run_id=%s", run) == "SUCCEEDED"
            ),
            120,
        )
        print(reason, time.monotonic() - then, flush=True)
        assert (
            lab.one(
                "select count(*) from history where run_id=%s and data->>'event'='WorkflowStarted'",
                run,
            )
            == 1
        )
    print("AC-702 passed")


if __name__ == "__main__":
    with Lab() as lab:
        asyncio.run(outbox(lab))
        cold(lab)
