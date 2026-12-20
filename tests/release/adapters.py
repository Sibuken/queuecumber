# SPDX-FileCopyrightText: Queuecumber contributors

"""AC-702, AC-703. Only the host has access to Compose."""

import asyncio
import json
import os
import subprocess
import sys

import psycopg
from sqlalchemy import select, text
from sqlalchemy.ext.asyncio import AsyncSession, create_async_engine

from bench.cold import cold
from examples.lab.release import app, empty
from queuecumber.client import Client
from queuecumber.outbox import OutboxStart, enqueue, metrics, relay
from tests.release.lab import Lab, wait


async def _commit_orders(source: str) -> None:
    engine = create_async_engine(source.replace("postgresql:", "postgresql+psycopg:"))
    client = Client(app, "cloud", "test", engine)

    async with AsyncSession(engine) as session:
        for i in range(3):
            await session.execute(text("insert into orders values(:n)"), {"n": i})
            await enqueue(session, client, empty, str(i), key=str(i))
            if i == 2:
                await session.rollback()
            else:
                await session.commit()
        pending = await session.scalars(
            select(OutboxStart)
            .where(
                OutboxStart.namespace == "cloud",
                OutboxStart.tenant == "test",
                OutboxStart.workflow == empty.name,
                OutboxStart.accepted.is_(None),
                OutboxStart.review.is_(False),
            )
            .order_by(OutboxStart.request_key),
        )
        rows = pending.all()
        assert [row.request_key for row in rows] == ["0", "1"]
        assert all(
            row.request["key"] == row.request_key and row.attempts == 0 for row in rows
        )
    await engine.dispose()


def _business_schema(lab: Lab, business: str, target: str, source: str) -> None:
    lab.env["QUEUECUMBER_LISTEN_DSN"] = business
    try:
        assert "business outbox" in lab.cmd(
            *lab.runner,
            "queuecumber",
            "db",
            "migrate",
            check=False,
        )
    finally:
        lab.env["QUEUECUMBER_LISTEN_DSN"] = target
    with psycopg.connect(source) as db:
        assert db.execute("select to_regnamespace('queuecumber')").fetchone() == (None,)
        assert (
            db.execute("""select tablename from pg_tables
            where schemaname not in ('pg_catalog','information_schema')""").fetchall()
            == [("qc_starts",)]
        )
        assert db.execute(
            "select to_regclass('qc_starts_due') is not null",
        ).fetchone() == (True,)
        db.execute("create table orders(id int)")


def outbox(lab: Lab) -> None:
    """Verify delivery across separate business and journal databases."""
    lab.db.execute("create database business")
    source = lab.dsn.rsplit("/", 1)[0] + "/business"
    target = lab.env["QUEUECUMBER_LISTEN_DSN"]
    business = target.rsplit("/", 1)[0] + "/business"
    lab.env["QUEUECUMBER_OUTBOX_DSN"] = business
    lab.env["QUEUECUMBER_DSN"] = target

    def cli(action: str, *, check: bool = True) -> str:
        return lab.cmd(
            "docker",
            "run",
            "--rm",
            "--network",
            lab.network,
            "-e",
            "QUEUECUMBER_OUTBOX_DSN",
            *(["-e", "QUEUECUMBER_DSN"] if action == "relay" else []),
            lab.image,
            "queuecumber",
            "outbox",
            action,
            check=check,
        )

    cli("migrate")
    cli("migrate")
    _business_schema(lab, business, target, source)
    lab.env["QUEUECUMBER_OUTBOX_DSN"] = target
    assert "Outbox command failed" in cli("migrate", check=False)
    assert not lab.one(
        "select exists(select from pg_tables where tablename='qc_starts')",
    )
    lab.env["QUEUECUMBER_OUTBOX_DSN"] = business
    asyncio.run(_commit_orders(source))
    cli("migrate")
    assert json.loads(cli("status"))["pending"] == 2
    assert lab.one("select count(*) from runs") == 0
    assert lab.one("select to_regclass('public.orders')") is None
    env = os.environ | {"SOURCE": source, "TARGET": lab.dsn}
    process = subprocess.run(
        [sys.executable, "-m", "tests.release.crash"],
        check=False,
        env=env,
        timeout=12,
    )
    assert process.returncode == 42
    first = lab.one("select run_id from runs")
    assert first
    with psycopg.connect(source, autocommit=True) as db:
        db.execute("update qc_starts set due=now()")
        assert metrics(db)["pending"] == 2
        assert json.loads(cli("relay")) == {"delivered": 2}
        assert json.loads(cli("relay")) == {"delivered": 0}
        assert json.loads(cli("status"))["pending"] == 0
        assert db.execute("select count(*) from orders").fetchone() == (2,)
        assert db.execute(
            "select count(*) from qc_starts where accepted=%s",
            (first,),
        ).fetchone() == (1,)
        db.execute(
            "update qc_starts set accepted=null,deadline=now() where accepted=%s",
            (first,),
        )
        with subprocess.Popen(
            [sys.executable, "-m", "queuecumber.outbox", "relay", "--watch"],
            env=os.environ
            | {"QUEUECUMBER_OUTBOX_DSN": source, "QUEUECUMBER_DSN": lab.dsn},
        ) as watcher:
            try:
                wait(lambda: metrics(db)["review"] == 1, seconds=10)
                assert watcher.poll() is None
            finally:
                watcher.terminate()
                watcher.wait(timeout=5)
        assert relay(db, lab.db) == 0
        assert metrics(db)["review"] == 1
    assert json.loads(cli("status"))["review"] == 1
    del lab.env["QUEUECUMBER_OUTBOX_DSN"], lab.env["QUEUECUMBER_DSN"]
    assert lab.one("select count(*) from runs") == 2
    print("AC-703 passed", flush=True)


if __name__ == "__main__":
    with Lab() as lab:
        outbox(lab)
        cold(lab)
