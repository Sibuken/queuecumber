# SPDX-FileCopyrightText: Queuecumber contributors

"""ES02-03. Atomic event starts with independent PostgreSQL and broker observers."""

import socket
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path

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
    http_get,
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

STARTS = ["imports.v1", "other.v1"]
SCOPE_BOTH = SCOPE | {"targets": ["imports.v1"], "start_targets": STARTS}


def imports(env):
    env["QUEUECUMBER_APP"] = "event_imports:app"
    command(BIN, "db", "migrate", env=env)
    return manifest(env)["subscriptions"][0]


def test_es02_atomic_start_and_scope():
    with database(migrate=False) as env, connect(env) as db:
        plan = imports(env)
        for key in ["east", "west"]:
            add(db, plan, key)
        for grants in (
            SCOPE | {"targets": STARTS},
            SCOPE_BOTH | {"start_targets": ["imports.v1"]},
        ):
            insufficient = register(db, plan, scopes=[grants])
            assert worker(db, "claim", insufficient) == []
        sid = register(db, plan, scopes=[SCOPE_BOTH])
        tokens = {r["token"]["id"]: r["token"] for r in worker(db, "claim", sid)}
        for assigned in tokens.values():
            assert worker(db, "status", sid, token=assigned, state="RUNNING")
        token = tokens["east"]
        msg = {
            "outcome": "start",
            "workflow": "imports.v1",
            "schema_id": plan["rules"][1]["schema_id"],
            "event_id": "event-1",
            "input": {"installation": "east", "object_id": "a"},
        }
        assert send(db, token, msg | {"workflow": "unknown"}) == "denied"
        assert send(db, token, msg | {"schema_id": "unknown"}) == "denied"
        with db.transaction(force_rollback=True):
            assert send(db, token, msg)["outcome"] == "started"
        assert db.execute("select count(*) from request_keys").fetchone() == (0,)
        assert db.execute("select count(*) from runs").fetchone() == (0,)

        def deliver(_):
            with connect(env) as peer:
                return send(peer, token, msg)

        with ThreadPoolExecutor(6) as pool:
            replies = list(pool.map(deliver, range(12)))
        assert [x["outcome"] for x in replies].count("started") == 1
        assert [x["outcome"] for x in replies].count("duplicate") == 11
        run = replies[0]["run_id"]
        assert {x["run_id"] for x in replies} == {run}
        assert (
            send(db, token, msg | {"input": msg["input"] | {"object_id": "b"}})
            == "conflict"
        )
        # Even a duplicate requires a matching published registration.
        with db.transaction(force_rollback=True):
            db.execute(
                "update subscription_catalog set starts=jsonb_set("
                "starts, '{imports.v1,registration}',to_jsonb('stale'::text))",
            )
            assert send(db, token, msg) == "denied"
        assert send(db, tokens["west"], msg)["outcome"] == "started"
        assert send(db, token, msg | {"event_id": "event-2"})["outcome"] == "started"
        assert send(db, token, msg | {"workflow": "other.v1"})["outcome"] == "started"
        assert worker(db, "release", sid, token=token)
        assert send(db, token, msg | {"event_id": "event-3"}) == "fenced"
        successor = register(db, plan, scopes=[SCOPE_BOTH])
        new = worker(db, "claim", successor)[0]["token"]
        assert worker(db, "status", successor, token=new, state="RUNNING")
        assert send(db, new, msg) == {"outcome": "duplicate", "run_id": run}
        assert db.execute("select count(*) from runs").fetchone() == (4,)
        assert db.execute(
            "select count(*) from request_keys where not isfinite(expires_at)",
        ).fetchone() == (4,)


def test_es03_commit_boundary_and_recovery(tmp_path: Path) -> None:
    with (
        database(migrate=False) as env,
        connect(env) as db,
        brokers(env, tmp_path) as nodes,
    ):
        plan = imports(env)
        ch = channel(env, nodes["east"][0])
        entry = prepare(env, nodes, tmp_path)[0] | {
            "targets": ["imports.v1"],
            "start_targets": STARTS,
        }
        with socket.socket() as sock:
            sock.bind(("127.0.0.1", 0))
            port = sock.getsockname()[1]
        runtime = worker_env(env, tmp_path, [entry]) | {
            "QUEUECUMBER_HTTP": f"127.0.0.1:{port}",
        }
        add(db, plan, "east", config=config(entry))
        event = {
            "kind": "import",
            "id": "private-id",
            "object_id": "r-7",
            "tenant": "spoof",
            "source_id": "spoof",
            "namespace": "spoof",
        }

        def metric(name, n):
            body = http_get(port, "/metrics")[1]
            assert "private-id" not in body
            return (
                f'queuecumber_subscription_{name}_total{{driver="rabbitmq"}} {n}\n'
                in body
            )

        # A deferred trigger aborts commit after the journal function returned.
        db.execute("""create function refuse() returns trigger language plpgsql as $$
            begin raise exception 'rollback'; end$$;
            create constraint trigger refuse after insert on runs
            deferrable initially deferred
            for each row execute function refuse()""")
        barrier = tmp_path / "before_ack"
        log = tmp_path / "first.log"
        with process(
            runtime | {"QC_TEST": "1", "QC_SUB_FAULT_DIR": str(tmp_path)},
            log,
        ) as reader:
            wait_for(lambda: status(db, "east")["state"] == "RUNNING")
            owner = status(db, "east")["owner"]
            publish(ch, event)
            wait_for(lambda: status(db, "east")["reconnects"] > 0)
            assert metric("accepted", 0)
            assert not metric("start_write_error", 0)
            for table in ("request_keys", "runs", "commands", "history"):
                assert count(db, table) == 0
            db.execute("drop trigger refuse on runs")
            wait_for(lambda: metric("accepted", 1))
            assert metric("started", 1)
            assert count(db, "commands") == 1
            assert db.execute("select namespace,tenant,input from runs").fetchone() == (
                "cloud",
                "test",
                {"installation": "east", "object_id": "r-7"},
            )
            barrier.touch()
            publish(ch, event | {"id": "second"})
            wait_for(lambda: "commit barrier" in log.read_text())
            assert count(db, "runs") == 2
            reader.kill()
            reader.wait(timeout=5)
        wait_for(lambda: queue_count(ch) == 1)
        barrier.unlink()

        # Execute both committed starts while no reader owns the unacked message.
        executor = runtime | {
            "QUEUECUMBER_SUBSCRIPTIONS": "0",
            "QUEUECUMBER_POOLS": '{"workflow":1}',
            "QUEUECUMBER_HTTP": "127.0.0.1:0",
        }
        with process(executor, tmp_path / "executor.log", only=False):
            wait_for(
                lambda: (
                    db.execute(
                        "select count(*) from runs where status='SUCCEEDED'",
                    ).fetchone()
                    == (2,)
                ),
            )
            assert db.execute("select distinct result from runs").fetchall() == [
                ("east/r-7",),
            ]
        assert add(db, plan, "east", config=config(entry, "two"))["changed"]
        with process(runtime, tmp_path / "replacement.log"):
            wait_for(
                lambda: (
                    status(db, "east")["state"] == "RUNNING"
                    and status(db, "east")["owner"] != owner
                ),
                45,
            )
            wait_for(lambda: metric("start_duplicate", 1))
            publish(ch, event)
            publish(ch, event | {"object_id": "changed"})
            publish(ch, event | {"object_id": 42})
            publish(ch, event | {"kind": "notify"})
            wait_for(lambda: queue_count(ch, "resource.events.dead") == 3)
            assert metric("start_duplicate", 2)
            assert metric("start_conflict", 1)
            assert metric("invalid", 1)
            assert metric("started", 0)
            assert count(db, "runs") == 2
            assert count(db, "request_keys") == 2
            assert count(db) == 0
            assert queue_count(ch) == 0
        assert "private-id" not in log.read_text()
        ch.connection.close()


async def test_es02_authorize_each_start(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.syspath_prepend(str(Path(__file__).with_name("fixtures")))
    from event_imports import app, events

    seen = []

    def allow(_ns, _tenant, action, target):
        seen.append((action, target))
        return (action, target) != ("subscriptions.start", "other.v1")

    with database(migrate=False) as env, connect(env) as db:
        imports(env)
        engine = create_async_engine(
            env["QUEUECUMBER_DSN"].replace("postgresql:", "postgresql+psycopg:"),
        )
        client = Client(app, "cloud", "test", engine, authorize=allow)
        try:
            with pytest.raises(PermissionError, match="start"):
                await client.subscriptions.upsert(
                    "east",
                    subscription=events,
                    connection=RabbitMQ.Connection(
                        host="localhost",
                        credentials=SecretRef("test", version="one"),
                    ),
                )
            assert ("subscriptions.start", "imports.v1") in seen
            assert count(db, "subscriptions") == 0
        finally:
            await client.aclose()
            await engine.dispose()


def test_es02_start_only_and_tenant_isolation() -> None:
    with database(migrate=False) as env, connect(env) as db:
        plan = imports(env)
        catalog = manifest(env)
        start = plan["rules"][1]
        only = plan | {
            "version": "2",
            "rules": [start],
            "schemas": {start["schema_id"]: plan["schemas"][start["schema_id"]]},
        }
        from psycopg.types.json import Jsonb

        db.execute(
            "select publish_subscription('001',%s,%s)",
            (Jsonb(only), Jsonb(catalog["handlers"])),
        )
        msg = {
            "outcome": "start",
            "workflow": "imports.v1",
            "schema_id": start["schema_id"],
            "event_id": "same",
            "input": {"installation": "east", "object_id": "a"},
        }
        ids = set()
        for namespace, tenant in [
            ("cloud", "test"),
            ("cloud", "another"),
            ("other", "test"),
        ]:
            scope = {"namespace": namespace, "tenant": tenant}
            add(db, only, "east", version="2", **scope)
            sid = register(db, only, scopes=[SCOPE_BOTH | scope | {"targets": []}])
            token = worker(db, "claim", sid)[0]["token"]
            assert worker(db, "status", sid, token=token, state="RUNNING")
            assert send(db, token, msg | {"workflow": "other.v1"}) == "denied"
            reply = send(db, token, msg)
            assert reply["outcome"] == "started"
            ids.add(reply["run_id"])
            assert (
                send(
                    db,
                    token,
                    msg | {"tenant": "spoof", "namespace": "spoof", "source": "bad"},
                )["run_id"]
                == reply["run_id"]
            )
        assert len(ids) == 3
        assert count(db, "runs") == 3
