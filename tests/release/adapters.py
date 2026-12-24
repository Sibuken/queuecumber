# SPDX-FileCopyrightText: Queuecumber contributors

"""AC-702, AC-703. Only the host has access to Compose."""

import asyncio
import json
import subprocess

import psycopg
import pytest
from sqlalchemy import select, text
from sqlalchemy.ext.asyncio import AsyncSession, create_async_engine

from bench.cold import cold, watcher_binary
from examples.lab.release import app, empty
from queuecumber.outbox import Outbox, OutboxStart
from tests.release.lab import Lab, wait


async def _commit_orders(source: str) -> None:
    engine = create_async_engine(source.replace("postgresql:", "postgresql+psycopg:"))
    outbox = Outbox(app, "cloud", "test")

    async with AsyncSession(engine) as session:
        for i in range(3):
            await session.execute(text("insert into orders values(:n)"), {"n": i})
            intent = await outbox.enqueue(
                session,
                empty,
                str(i),
                key=str(i),
                workflow_id=f"order/{i}",
            )
            repeat = await outbox.enqueue(
                session,
                empty,
                str(i),
                key=str(i),
                workflow_id=f"order/{i}",
            )
            assert repeat.request["run"] == intent.request["run"]
            assert await outbox.get(session, empty, key=str(i)) is intent
            with pytest.raises(ValueError, match="outbox key conflict"):
                await outbox.enqueue(session, empty, "other", key=str(i))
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


def _interrupt_acknowledgement(lab: Lab, source: str) -> None:
    """Kill the real Rust relay between target commit and acknowledgement."""
    with psycopg.connect(source, autocommit=True) as db:
        db.execute("""
            create function pause_ack() returns trigger language plpgsql as $$
            begin
              perform pg_advisory_xact_lock(70603);
              raise exception 'source disconnected before acknowledgement';
            end $$;
            create trigger pause_ack before update of accepted on qc_starts
            for each row when (new.accepted is not null)
            execute function pause_ack()
        """)
        db.execute("select pg_advisory_lock(70603)")
        relay = lab.cmd(
            "docker",
            "run",
            "--rm",
            "-d",
            "--network",
            lab.network,
            "-e",
            "QUEUECUMBER_DSN",
            "-e",
            "QUEUECUMBER_OUTBOX_DSN",
            lab.image,
            "queuecumber",
            "outbox",
            "relay",
        )
        try:
            wait(
                lambda: db.execute(
                    "select 1 from pg_stat_activity where pg_backend_pid() "
                    "= any(pg_blocking_pids(pid))",
                ).fetchone(),
                seconds=12,
            )
            assert lab.one("select count(*) from runs") == 1
        finally:
            lab.cmd("docker", "kill", relay, check=False)
            db.execute("select pg_advisory_unlock(70603)")
        db.execute("drop trigger pause_ack on qc_starts")
        db.execute("drop function pause_ack()")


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
    _interrupt_acknowledgement(lab, source)
    first = lab.one("select run_id from runs")
    assert first
    with psycopg.connect(source, autocommit=True) as db:
        db.execute("update qc_starts set due=now()")
        assert json.loads(cli("status"))["pending"] == 2
        assert json.loads(cli("relay")) == {"delivered": 2}
        assert lab.one(
            "select array_agg(workflow_id order by workflow_id) from runs",
        ) == ["order/0", "order/1"]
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
        watcher = lab.cmd(
            "docker",
            "run",
            "--rm",
            "-d",
            "--network",
            lab.network,
            "-e",
            "QUEUECUMBER_DSN",
            "-e",
            "QUEUECUMBER_OUTBOX_DSN",
            "-e",
            "QUEUECUMBER_RELAY_CONCURRENCY=2",
            lab.image,
            "queuecumber",
            "outbox",
            "relay",
            "--watch",
        )
        try:
            wait(lambda: json.loads(cli("status"))["review"] == 1, seconds=10)
            assert (
                lab.cmd("docker", "inspect", "-f", "{{.State.Running}}", watcher)
                == "true"
            )
        finally:
            lab.cmd("docker", "stop", "-t", "20", watcher, check=False)
        assert json.loads(cli("relay")) == {"delivered": 0}
    assert json.loads(cli("status"))["review"] == 1
    del lab.env["QUEUECUMBER_OUTBOX_DSN"], lab.env["QUEUECUMBER_DSN"]
    assert lab.one("select count(*) from runs") == 2
    print("AC-703 passed", flush=True)


def watcher_guard(lab: Lab) -> None:
    """AC-702. Only a live, continuously polling observer allows scale-to-zero."""
    project = lab.name + "a"
    env = lab.env | {
        "WATCH_DSN": lab.dsn,
        "QC_BUILD": "a",
        "COMPOSE_FILE": str(lab.compose_file),
    }
    cmd = [watcher_binary(lab), "watch", project]

    def check(minimum: int, build: str = "a") -> bool:
        result = subprocess.run(  # noqa: S603 - Locally built test binary.
            [*cmd, "--check-minimum", str(minimum)],
            env=env | {"QC_BUILD": build},
            capture_output=True,
            timeout=8,
            check=False,
        )
        if result.returncode:
            assert b"scale-to-zero requires a live watcher" in result.stderr
        return result.returncode == 0

    assert check(1)
    assert not check(0)
    with subprocess.Popen(cmd, env=env) as observer:  # noqa: S603 - Test binary.
        try:
            wait(lambda: check(0), seconds=10)
            assert not check(0, "other")
        finally:
            observer.terminate()
            observer.wait(timeout=5)
    lab.db.execute(
        "update watchers set expires_at=now() where project=%s and build='a'",
        (project,),
    )
    assert not check(0)
    print("AC-702 observer guard passed", flush=True)


if __name__ == "__main__":
    with Lab() as lab:
        outbox(lab)
        cold(lab)
        watcher_guard(lab)
