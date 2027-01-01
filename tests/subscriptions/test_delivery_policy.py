# SPDX-FileCopyrightText: Queuecumber contributors

"""ES05-07. Placement, retention, deterministic rejects and independent deliveries."""

import json
from pathlib import Path
from secrets import token_hex

import pytest
from sqlalchemy.ext.asyncio import create_async_engine

from queuecumber import Client
from queuecumber.subscriptions import RabbitMQ, SecretRef
from tests.subscriptions.lab import (
    BIN,
    SCOPE,
    add,
    brokers,
    channel,
    command,
    config,
    connect,
    count,
    database,
    manifest,
    prepare,
    process,
    publish,
    queue_count,
    register,
    send,
    status,
    wait_for,
    worker,
    worker_env,
)

GRANTS = {"targets": ["guarded"], "start_targets": ["guarded", "numbers"]}


def imports(env):
    env["QUEUECUMBER_APP"] = "parallel_imports:app"
    command(BIN, "db", "migrate", env=env)
    return next(s for s in manifest(env)["subscriptions"] if s["version"] == "1")


async def test_es05_placement_and_read_permissions(monkeypatch: pytest.MonkeyPatch):
    monkeypatch.syspath_prepend(str(Path(__file__).with_name("fixtures")))
    from parallel_imports import app, events

    with database(migrate=False) as env, connect(env) as db:
        plan = imports(env)
        db.execute(command(BIN, "db", "sql", "roles", env=env))
        engine = create_async_engine(
            env["QUEUECUMBER_DSN"].replace("postgresql:", "postgresql+psycopg:"),
            connect_args={"options": "-c role=qc_subscription_admin"},
        )
        read_only = False

        def authorize(_ns, _tenant, op, _target):
            return not read_only or op in {
                "subscriptions.get",
                "subscriptions.definition",
                "subscriptions.list",
            }

        client = Client(app, "cloud", "test", engine, authorize=authorize)
        api = client.subscriptions

        async def check(key="east", version="one"):
            return await api.validate(
                key,
                subscription=events,
                connection=RabbitMQ.Connection(
                    host="localhost",
                    credentials=SecretRef("test", version=version),
                ),
            )

        try:
            snapshot = await check()
            assert snapshot.published
            assert not snapshot.binding
            assert not snapshot.ready
            register(
                db,
                plan,
                scopes=[SCOPE | {"start_targets": GRANTS["start_targets"]}],
            )
            assert (await check()).secret_version
            assert not (await check()).targets
            sid = register(db, plan, scopes=[SCOPE | GRANTS], capacity=1)
            assert not (await check(version="two")).secret_version
            assert (await check()).ready
            assert count(db, "subscriptions") == 0
            add(db, plan, "east")
            assert len(worker(db, "claim", sid)) == 1
            assert (await check()).ready
            assert not (await check("west")).available
            read_only = True
            page = await api.list(subscription=events)
            assert [item.id for item in page.items] == ["east"]
            with pytest.raises(PermissionError, match="validate"):
                await check()
            read_only = False
            db.execute("drop function subscription_validate(jsonb)")
            with pytest.raises(NotImplementedError, match="V18"):
                await check()
        finally:
            await client.aclose()
            await engine.dispose()


def test_es06_expiry_owned_by_plan():
    with database(migrate=False) as env, connect(env) as db:
        plan = imports(env)
        add(db, plan, "east")
        sid = register(db, plan, scopes=[SCOPE | GRANTS])
        token = worker(db, "claim", sid)[0]["token"]
        assert worker(db, "status", sid, token=token, state="RUNNING")
        msg = {
            "outcome": "start",
            "workflow": "numbers",
            "schema_id": plan["rules"][2]["schema_id"],
            "event_id": "a",
            "input": 1.0,
            "ttl_ms": 1,
        }
        original = send(db, token, msg)
        assert original["outcome"] == "started"
        expiry = "select expires_at from request_keys where workflow='numbers'"
        old = db.execute(expiry).fetchone()
        assert db.execute(
            "select expires_at-clock_timestamp() between interval '23 hours' "
            "and interval '24 hours' from request_keys",
        ).fetchone() == (True,)
        assert send(db, token, msg) == original | {"outcome": "duplicate"}
        assert db.execute(expiry).fetchone() == old
        db.execute("update request_keys set expires_at=now()-interval '1 second'")
        fresh = send(db, token, msg)
        assert fresh["outcome"] == "started"
        assert fresh["run_id"] != original["run_id"]
        assert count(db, "runs") == 2
        assert count(db, "request_keys") == 1
        assert (
            send(
                db,
                token,
                msg
                | {
                    "workflow": "guarded",
                    "schema_id": plan["rules"][1]["schema_id"],
                    "input": "locked",
                },
            )["outcome"]
            == "started"
        )
        assert db.execute(
            "select isfinite(expires_at) from request_keys where workflow='guarded'",
        ).fetchone() == (False,)

        # A long resource key could exceed the B-tree limit and block the queue.
        delivery = msg | {
            "workflow": "guarded",
            "schema_id": plan["rules"][1]["schema_id"],
            "event_id": "long",
            "input": token_hex(4096),
        }
        assert send(db, token, delivery) == "scheduling_key"
        assert count(db, "runs") == 3


def test_es07_hot_queue(tmp_path: Path):
    with (
        database(migrate=False) as env,
        connect(env) as db,
        brokers(env, tmp_path) as nodes,
    ):
        plan = imports(env)
        entry = prepare(env, nodes, tmp_path)[0] | GRANTS | {"wait_ms": 25000}
        runtime = worker_env(env, tmp_path, [entry])
        preview = json.loads(command(BIN, "worker", "plan", "--json", env=runtime))
        limits = preview["subscriptions"]
        assert limits["prefetch"] == 4
        assert 0 < limits["capacity"] <= 8
        assert count(db, "subscription_capabilities") == 0
        ch = channel(env, nodes["east"][0])
        add(db, plan, "east", config=config(entry))
        with process(runtime, tmp_path / "reader.log"):
            wait_for(lambda: status(db, "east")["state"] == "RUNNING")
            event = {"kind": "lock", "id": "a", "value": "locked"}
            publish(ch, event)
            wait_for(lambda: count(db, "runs") == 1)
            publish(ch, event | {"id": "b"})
            publish(ch, event | {"value": "changed"})
            publish(ch, event | {"id": "c", "value": "a\x00b"})
            publish(ch, event | {"id": "d", "value": ""})
            publish(ch, event)
            dead = "resource.events.dead"
            wait_for(lambda: queue_count(ch, dead) == 4)
            assert count(db, "runs") == 1

            # Do not let a missing recipient block all other deliveries.
            publish(ch, {"kind": "notify", "id": "delayed"})
            lease = "select lease_until from subscription_owners where id='east'"
            initial = db.execute(lease).fetchone()
            for number in [1e16, 1e17]:
                publish(ch, {"kind": "scale", "id": str(number), "value": number})
            wait_for(lambda: count(db, "runs") == 3, seconds=2)
            # A local safety deadline must not drain the queue when the
            # assignment is still current and the journal extended its lease.
            wait_for(lambda: db.execute(lease).fetchone() != initial, seconds=21)
            publish(ch, {"kind": "scale", "id": "last", "value": 1e18})
            wait_for(lambda: count(db, "runs") == 4, seconds=2)
            assert queue_count(ch, dead) == 4
            wait_for(lambda: queue_count(ch, dead) == 5)
            assert status(db, "east")["reconnects"] == 0
            assert count(db) == 0
        assert queue_count(ch) == 0
        ch.connection.close()
        executor = runtime | {
            "QUEUECUMBER_SUBSCRIPTIONS": "0",
            "QUEUECUMBER_POOLS": '{"workflow":1}',
        }
        with process(executor, tmp_path / "executor.log", only=False):
            wait_for(
                lambda: (
                    db.execute(
                        "select count(*) from runs where status='SUCCEEDED'",
                    ).fetchone()
                    == (4,)
                ),
            )
            assert db.execute(
                "select result from runs where workflow='numbers' order by result",
            ).fetchall() == [(1e16,), (1e17,), (1e18,)]
