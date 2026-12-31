# SPDX-FileCopyrightText: Queuecumber contributors

"""Independent observations of real AMQP delivery, fencing and settlement."""

import json
from pathlib import Path
from uuid import uuid4

from tests.subscriptions.lab import (
    brokers,
    channel,
    connect,
    database,
    manifest,
    op,
    process,
    wait_for,
    worker_env,
)
from tests.subscriptions.test_registry import add, start


def binding(key, port, path, *, tls=False):
    endpoint = {
        "host": "localhost" if tls else "127.0.0.1",
        "port": port,
        "virtual_host": "/",
        "tls_profile": "lab" if tls else "local",
    }
    return {
        "namespace": "cloud",
        "tenant": "test",
        "name": "resources",
        "id": key,
        "targets": ["resources.wait.v1"],
        "endpoint": endpoint,
        "secret_id": "lab",
        "versions": {
            "one": str(path / "secret.json"),
            "two": str(path / "second.json"),
        },
        "allow_plain": not tls,
        "tls_roots": str(path / "tls/ca.pem"),
    }


def config(entry, version="one"):
    return {
        "endpoint": entry["endpoint"],
        "credential": {"kind": "ref", "id": "lab", "version": version},
        "metadata": {},
    }


def status(db, key):
    return op(db, "get", namespace="cloud", tenant="test", id=key)


def change(db, key, action, **kw):
    return op(
        db,
        action,
        **(
            {
                "namespace": "cloud",
                "tenant": "test",
                "id": key,
                "request_id": str(uuid4()),
            }
            | kw
        ),
    )


def event(key, **values):
    return {
        "id": key,
        "kind": "resource.ready",
        "data": {"key": "r-7", "state": "READY"},
        **values,
    }


def publish(ch, item):
    ch.basic_publish(
        "",
        "resource.events",
        json.dumps(item).encode() if not isinstance(item, bytes) else item,
    )


def test_ac16_dual(tmp_path: Path) -> None:
    from tests.subscriptions.lab import BIN, command

    with database() as env, connect(env) as db, brokers(env, tmp_path) as nodes:
        entries = [
            binding(node, ports[int(node == "west")], tmp_path, tls=node == "west")
            for node, ports in nodes.items()
        ]
        plan = manifest(env)["subscriptions"][0]
        channels = {name: channel(env, ports[0]) for name, ports in nodes.items()}
        secret = json.dumps({"username": "lab", "password": env["QC_LAB_PASSWORD"]})
        (tmp_path / "secret.json").write_text(secret)
        (tmp_path / "second.json").write_text(secret)
        runtime = worker_env(env, tmp_path, entries)
        with process(runtime, tmp_path / "worker.log") as worker:

            def alive():
                assert worker.poll() is None, (tmp_path / "worker.log").read_text()[
                    -400:
                ]
                return (
                    db.execute(
                        "select count(*) from subscription_capabilities",
                    ).fetchone()[0]
                    == 1
                )

            wait_for(alive)
            for entry in entries:
                assert add(db, plan, entry["id"], config=config(entry))["changed"]
            for name, ch in channels.items():
                wait_for(lambda name=name: status(db, name)["state"] == "RUNNING")
                run = start(db, "resource/" + name + "/r-7")
                body = (
                    event("same")
                    if name == "east"
                    else {
                        "message": json.dumps(
                            {
                                "event_id": "same",
                                "type": "resource.ready",
                                "resource": {"id": "r-7", "state": "READY"},
                            },
                        ),
                    }
                )
                (tmp_path / "plan.json").write_text(json.dumps(plan))
                (tmp_path / "delivery.json").write_text(
                    json.dumps(
                        {
                            "source_id": name,
                            "body": body,
                            "metadata": {},
                            "headers": {},
                            "routing_key": "resource.events",
                        },
                    ),
                )
                offline = json.loads(
                    command(
                        BIN,
                        "subscriptions",
                        "test",
                        "--plan",
                        tmp_path / "plan.json",
                        "--input",
                        tmp_path / "delivery.json",
                        env=env,
                    ),
                )
                assert offline["workflow_id"] == "resource/" + name + "/r-7"
                assert offline["signal_id"] == f'["{name}","same"]'
                assert offline["payload"] == {"resource_id": "r-7", "state": "ready"}
                publish(ch, body)
                wait_for(
                    lambda run=run: (
                        db.execute(
                            "select count(*) from signals where run_id=%s",
                            (run,),
                        ).fetchone()[0]
                        == 1
                    ),
                )
                assert db.execute(
                    "select signal_id,payload from signals where run_id=%s",
                    (run,),
                ).fetchone() == (
                    f'["{name}","same"]',
                    {"resource_id": "r-7", "state": "ready"},
                )
            assert change(db, "east", "remove")["changed"]
            wait_for(
                lambda: (
                    channels["east"]
                    .queue_declare("resource.events", passive=True)
                    .method.consumer_count
                    == 0
                ),
            )
            assert (
                channels["west"]
                .queue_declare("resource.events", passive=True)
                .method.consumer_count
                == 1
            )
            publish(channels["west"], event("still-available"))
            wait_for(lambda: count(db) == 3)
            assert queue_count(channels["east"]) == 0
            for ch in channels.values():
                ch.connection.close()
        assert worker.returncode == 0
        assert env["QC_LAB_PASSWORD"] not in (tmp_path / "worker.log").read_text()


def count(db, table="signals"):
    from psycopg import sql

    return db.execute(
        sql.SQL("select count(*) from {}").format(sql.Identifier(table)),
    ).fetchone()[0]


def queue_count(ch, queue="resource.events"):
    return ch.queue_declare(queue, passive=True).method.message_count


def prepare(env, nodes, path):
    entries = [binding(node, ports[0], path) for node, ports in nodes.items()]
    auth = json.dumps({"username": "lab", "password": env["QC_LAB_PASSWORD"]})
    (path / "secret.json").write_text(auth)
    (path / "second.json").write_text(auth)
    return entries


def test_ac18_ac20_delivery(tmp_path: Path) -> None:
    import time

    with database() as env, connect(env) as db, brokers(env, tmp_path) as nodes:
        ch = channel(env, nodes["east"][0])
        entry = prepare(env, nodes, tmp_path)[0] | {"wait_ms": 1200}
        plan = manifest(env)["subscriptions"][0]
        address = "resource/east/r-7"
        runtime = worker_env(env, tmp_path, [entry])
        with process(runtime, tmp_path / "worker.log"):
            add(db, plan, "east", config=config(entry))
            wait_for(lambda: status(db, "east")["state"] == "RUNNING")
            run_a = start(db, address)
            original = event(
                "a",
                expected_run_id=run_a,
                namespace="spoof",
                tenant="other",
            )
            publish(ch, original)
            wait_for(lambda: count(db) == 1)
            direct = start(db, "early-direct")
            publish(ch, event("d", kind="resource.direct", run_id=direct))
            wait_for(lambda: count(db) == 2)
            assert count(db, "signal_receipts") == 1
            publish(ch, b"not JSON")
            publish(ch, b" " * 1048577)
            publish(ch, event("a", data={"key": "r-7", "state": "changed"}))
            wait_for(lambda: queue_count(ch, "resource.events.dead") == 3)
            with process(
                runtime
                | {
                    "QUEUECUMBER_SUBSCRIPTIONS": "0",
                    "QUEUECUMBER_POOLS": '{"workflow":1}',
                },
                tmp_path / "normal.log",
                only=False,
            ):

                def state(key):
                    return db.execute(
                        "select status from runs where run_id=%s",
                        (key,),
                    ).fetchone()[0]

                wait_for(
                    lambda: all(state(k) == "SUCCEEDED" for k in (run_a, direct)),
                )
                run_b = start(db, address)
                wait_for(lambda: state(run_b) == "WAITING")
                publish(ch, original)
                publish(ch, event("late", expected_run_id=run_a))
                wait_for(lambda: queue_count(ch, "resource.events.dead") == 4)
                assert count(db) == 2
                publish(ch, event("b", expected_run_id=run_b))
                wait_for(lambda: state(run_b) == "SUCCEEDED")
                run_c = start(db, "direct")
                wait_for(lambda: state(run_c) == "WAITING")
                publish(ch, event("c", kind="resource.direct", run_id=run_c))
                wait_for(lambda: state(run_c) == "SUCCEEDED")
                assert count(db, "signal_receipts") == 2
                publish(ch, event("waiting"))
                time.sleep(0.15)
                late = start(db, address)
                wait_for(lambda: state(late) == "SUCCEEDED")
                publish(ch, event("timeout"))
                wait_for(lambda: queue_count(ch, "resource.events.dead") == 5)
                ambiguous = start(db, address)
                start(db, address)
                publish(ch, event("ambiguous", expected_run_id=ambiguous))
                wait_for(lambda: queue_count(ch, "resource.events.dead") == 6)
                publish(ch, event("unmatched", kind="ignore"))
                wait_for(lambda: queue_count(ch) == 0)
                assert count(db) == 5
                assert count(db, "signal_receipts") == 3
                assert db.execute(
                    "select count(*) from history "
                    "where data->>'event'='SignalReceived'",
                ).fetchone() == (5,)
        ch.connection.close()


def test_ac19_commit_crash(tmp_path: Path) -> None:
    from tests.subscriptions.lab import BIN, command

    with database() as env, connect(env) as db, brokers(env, tmp_path) as nodes:
        ch = channel(env, nodes["east"][0])
        entry = prepare(env, nodes, tmp_path)[0]
        plan = manifest(env)["subscriptions"][0]
        runtime = worker_env(env, tmp_path, [entry])
        faulty = runtime | {"QC_TEST": "1", "QC_SUB_FAULT_DIR": str(tmp_path)}
        address = "resource/east/r-7"
        add(db, plan, "east", config=config(entry))
        with process(
            runtime
            | {"QUEUECUMBER_SUBSCRIPTIONS": "0", "QUEUECUMBER_POOLS": '{"workflow":1}'},
            tmp_path / "workflow.log",
            only=False,
        ):
            for point in ["after_commit", "before_ack"]:
                path = tmp_path / point
                path.touch()
                log = tmp_path / (point + ".log")
                first = start(db, address)
                with process(faulty, log) as old:
                    wait_for(lambda: status(db, "east")["state"] == "RUNNING")
                    previous = status(db, "east")["owner"]
                    publish(ch, event(point))
                    wait_for(
                        lambda first=first: (
                            db.execute(
                                "select status from runs where run_id=%s",
                                (first,),
                            ).fetchone()
                            == ("SUCCEEDED",)
                        ),
                    )
                    if point == "before_ack":
                        wait_for(lambda log=log: "commit barrier" in log.read_text())
                        old.kill()
                        old.wait()
                    else:
                        wait_for(lambda: status(db, "east")["reconnects"] > 0)
                path.unlink()
                wait_for(lambda: queue_count(ch) == 1)
                if point == "before_ack":
                    catalog = manifest(env)
                    updated = plan | {"version": "compatible"}
                    catalog["subscriptions"].append(updated)
                    Path(runtime["QUEUECUMBER_CATALOG_FILE"]).write_text(
                        json.dumps(catalog),
                    )
                    command(BIN, "db", "migrate", env=runtime)
                    assert add(
                        db,
                        updated,
                        "east",
                        version="compatible",
                        config=config(entry),
                    )["changed"]
                second = start(db, address)
                with process(runtime, tmp_path / (point + "-new.log")):
                    wait_for(
                        lambda previous=previous: (
                            status(db, "east")["state"] == "RUNNING"
                            and status(db, "east")["owner"] != previous
                        ),
                        44,
                    )
                    wait_for(lambda: queue_count(ch) == 0)
                    publish(ch, event("follow-" + point, expected_run_id=second))
                    wait_for(
                        lambda second=second: (
                            db.execute(
                                "select status from runs where run_id=%s",
                                (second,),
                            ).fetchone()
                            == ("SUCCEEDED",)
                        ),
                    )
                    assert db.execute(
                        "select signal_id from signals where run_id=%s",
                        (second,),
                    ).fetchall() == [(f'["east","follow-{point}"]',)]
                    assert db.execute(
                        "select count(*) from signals where run_id=%s",
                        (first,),
                    ).fetchone() == (1,)
                    assert db.execute(
                        "select count(*) from signal_receipts where run_id=%s",
                        (first,),
                    ).fetchone() == (1,)
                    assert db.execute(
                        "select count(*) from history where run_id=%s "
                        "and data->>'event'='SignalReceived'",
                        (first,),
                    ).fetchone() == (1,)
                    assert queue_count(ch, "resource.events.dead") == 0
        ch.connection.close()


async def test_ac10_ac26_inline(tmp_path: Path, monkeypatch) -> None:
    import asyncio

    import pytest
    from psycopg.types.json import Jsonb
    from sqlalchemy import event as sql_event
    from sqlalchemy.ext.asyncio import create_async_engine

    from queuecumber import Client
    from queuecumber.settings import SecretStr
    from queuecumber.subscriptions import (
        InlineCredentials,
        InvalidConfiguration,
        RabbitMQ,
        ReaderFailed,
    )
    from tests.subscriptions.lab import BIN, command, docker

    monkeypatch.syspath_prepend(str(Path(__file__).with_name("fixtures")))
    from resources import app, events

    with database() as env, connect(env) as db, brokers(env, tmp_path) as nodes:
        monkeypatch.setattr("queuecumber._subscriptions._native_binary", lambda: BIN)
        identities = [tmp_path / "old", tmp_path / "new"]
        public = [
            json.loads(command(BIN, "subscriptions", "keygen", path, env=env))[
                "recipient"
            ]
            for path in identities
        ]
        monkeypatch.setenv("QUEUECUMBER_SUBSCRIPTION_RECIPIENT", public[0])
        engine = create_async_engine(
            env["QUEUECUMBER_DSN"].replace("postgresql:", "postgresql+psycopg:"),
        )
        client = Client(app, "cloud", "test", engine, authorize=lambda *_: True)
        api = client.subscriptions
        password = env["QC_LAB_PASSWORD"]
        entry = binding("east", nodes["east"][0], tmp_path) | {"inline": True}
        ch = channel(env, nodes["east"][0])

        spawn = asyncio.create_subprocess_exec
        recordings = []

        async def watch_argv(*args: str, **kwargs):
            recordings.append(
                password not in repr(args) and Path(args[0]).is_absolute(),
            )
            return await spawn(*args, **kwargs)

        monkeypatch.setattr(asyncio, "create_subprocess_exec", watch_argv)

        @sql_event.listens_for(engine.sync_engine, "before_cursor_execute")
        def watch_statement(_conn, _cursor, statement, parameters, _context, _many):
            recordings.append(password not in repr((statement, parameters)))

        def conn(secret):
            return RabbitMQ.Connection(
                **entry["endpoint"],
                credentials=InlineCredentials("lab", SecretStr(secret), "one"),
            )

        assert password not in repr(conn(password))
        with monkeypatch.context() as scoped:
            scoped.setenv("QUEUECUMBER_SUBSCRIPTION_RECIPIENT", "invalid")
            with pytest.raises(InvalidConfiguration) as failure:
                await api.upsert("east", subscription=events, connection=conn(password))
            assert password not in repr(failure.value)
        db.execute("listen qc_subscriptions")
        res = await api.upsert("east", subscription=events, connection=conn(password))
        notes = list(db.notifies(timeout=2, stop_after=1))
        assert [n.payload for n in notes] == [""]
        db.execute("unlisten qc_subscriptions")
        assert not (
            await api.upsert("east", subscription=events, connection=conn("ignored"))
        ).changed
        assert password not in repr(await api.get("east"))
        assert password not in repr(await api.list())
        assert len(recordings) >= 5
        assert all(recordings)
        previous = None
        for i in [0, 1]:
            runtime = worker_env(
                env,
                tmp_path,
                [entry],
                identities={public[i]: str(identities[i])},
            )
            assert password not in repr(runtime)
            with process(runtime, tmp_path / f"owner{i}.log") as owner:
                wait_for(
                    lambda previous=previous: (
                        status(db, "east")["state"] == "RUNNING"
                        and status(db, "east")["owner"] != previous
                    ),
                    44,
                )
                previous = status(db, "east")["owner"]
                current = await api.wait_running(
                    "east",
                    revision=res.revision,
                    timeout=2,
                )
                assert current.owner == str(previous)
                assert current.applied_revision == res.revision
                if not i:
                    owner.kill()
                    owner.wait()
                else:
                    start(db, "resource/east/r-7")
                    publish(ch, event("recovered"))
                    wait_for(lambda: count(db) == 1)
            if not i:
                env["QUEUECUMBER_SUBSCRIPTION_RECIPIENT"] = public[1]
                result = command(
                    BIN,
                    "subscriptions",
                    "rotate-key",
                    identities[0],
                    env=env,
                )
                assert password not in result
                assert json.loads(result) == {"rotated": 1}
                identities[0].unlink()
        dump = docker(
            "exec",
            env["QC_DB_NAME"],
            "pg_dump",
            "-U",
            "postgres",
            "-d",
            "postgres",
            "--data-only",
        )
        assert password not in dump
        assert public[0] not in dump
        assert public[1] in dump
        assert "endpoint" not in repr(status(db, "east"))
        for log in tmp_path.glob("*.log"):
            assert password not in log.read_text()
        with process(worker_env(env, tmp_path, [entry]), tmp_path / "missing.log"):
            with pytest.raises(ReaderFailed) as failure:
                await api.wait_running("east", revision=res.revision, timeout=45)
            assert failure.value.error_kind == "credentials"
            assert password not in repr(failure.value)
        await engine.dispose()
        assert status(db, "east")["error_kind"] == "credentials"
        altered = entry["endpoint"] | {"virtual_host": "other"}
        db.execute(
            "update subscriptions set config=jsonb_set(config,'{endpoint}',%s)",
            (Jsonb(altered),),
        )
        change(db, "east", "restart")
        runtime = worker_env(
            env,
            tmp_path,
            [entry | {"endpoint": altered}],
            identities={public[1]: str(identities[1])},
        )
        with process(runtime, tmp_path / "binding.log"):
            wait_for(lambda: status(db, "east")["state"] == "FAILED")
            assert status(db, "east")["error_kind"] == "credentials"
        ch.connection.close()
        for log in tmp_path.glob("*.log"):
            assert password not in log.read_text()


def counters(db):
    return dict(
        db.execute("select id,channel_generation from subscription_owners order by id"),
    )


def test_ac11_ac12_ac17_rotation(tmp_path: Path) -> None:
    import secrets
    import subprocess

    from tests.subscriptions.lab import BIN, command, compose

    with database() as env, connect(env) as db, brokers(env, tmp_path) as nodes:
        entries = prepare(env, nodes, tmp_path)
        runtime = worker_env(env, tmp_path, entries)
        catalog = manifest(env)
        v1 = catalog["subscriptions"][0]
        v2 = v1 | {"version": "2"}
        catalog["subscriptions"].append(v2)
        Path(runtime["QUEUECUMBER_CATALOG_FILE"]).write_text(json.dumps(catalog))
        command(BIN, "db", "migrate", env=runtime)
        east = channel(env, nodes["east"][0])
        west = channel(env, nodes["west"][0])
        with process(runtime, tmp_path / "native.log", only=False):
            wait_for(lambda: count(db, "subscription_capabilities"))
            for entry in entries:
                add(db, v1, entry["id"], config=config(entry))
            wait_for(lambda: counters(db) == {"east": 1, "west": 1})
            config1 = config(entries[0])
            assert not add(db, v1, "east", config=config1)["changed"]
            changed = config1 | {"metadata": {"region": "east"}}
            assert add(db, v1, "east", config=changed)["changed"]
            wait_for(lambda: status(db, "east")["applied_revision"] == 2)
            assert add(db, v2, "east", version="2", config=changed)["changed"]
            wait_for(lambda: status(db, "east")["applied_revision"] == 3)
            assert counters(db) == {"east": 1, "west": 1}
            password = secrets.token_urlsafe(30)
            (tmp_path / "second.json").write_text(
                json.dumps({"username": "lab", "password": password}),
            )
            node = compose(env, "ps", "-q", "east")
            subprocess.run(
                ["docker", "exec", "-i", node, "rabbitmqctl", "change_password", "lab"],
                input=(password + "\n").encode(),
                capture_output=True,
                check=True,
                timeout=20,
            )
            assert add(db, v2, "east", version="2", config=config(entries[0], "two"))[
                "changed"
            ]
            run = start(db, "resource/west/r-7")
            publish(west, event("control"))
            wait_for(lambda: status(db, "east")["applied_revision"] == 4)
            assert counters(db) == {"east": 2, "west": 1}
            wait_for(
                lambda: (
                    db.execute(
                        "select status from runs where run_id=%s",
                        (run,),
                    ).fetchone()
                    == ("SUCCEEDED",)
                ),
            )
            # The worker must reconstruct state even if the notification cannot arrive.
            db.execute(
                "select pg_terminate_backend(pid) from pg_stat_activity "
                "where query like 'LISTEN qc_%' and pid<>pg_backend_pid()",
            )
            with db.transaction():
                db.execute("update subscriptions set revision=100 where id='east'")
                db.execute("update subscriptions set revision=2 where id='west'")
                db.execute("update subscription_sets set revision=revision+99")
            wait_for(
                lambda: (
                    status(db, "west")["applied_revision"] == 2
                    and status(db, "east")["applied_revision"] == 100
                ),
            )
            east.connection.close()
            compose(env, "exec", "-T", "east", "rabbitmqctl", "stop_app")
            wait_for(lambda: status(db, "east")["state"] == "RECONNECTING")
            run = start(db, "resource/west/r-7")
            publish(west, event("survives"))
            wait_for(
                lambda: (
                    db.execute(
                        "select status from runs where run_id=%s",
                        (run,),
                    ).fetchone()
                    == ("SUCCEEDED",)
                ),
            )
            compose(env, "exec", "-T", "east", "rabbitmqctl", "start_app")
            wait_for(lambda: status(db, "east")["state"] == "RUNNING", 55)
            assert 0 < status(db, "east")["reconnects"] < 20
            assert counters(db)["west"] == 1
            west.connection.close()


def test_ac21_ac31_failures(tmp_path: Path) -> None:
    import time

    from tests.subscriptions.lab import BIN, command

    with database() as env, connect(env) as db, brokers(env, tmp_path) as nodes:
        prepare(env, nodes, tmp_path)
        good = binding("east", nodes["east"][1], tmp_path, tls=True)
        wrong = good | {"endpoint": good["endpoint"] | {"host": "127.0.0.1"}}
        west = binding("west", nodes["west"][0], tmp_path)
        runtime = worker_env(env, tmp_path, [good, wrong, west])
        catalog = manifest(env)
        plan = catalog["subscriptions"][0]
        hold = plan | {"on_invalid": "hold", "version": "hold"}
        catalog["subscriptions"].append(hold)
        Path(runtime["QUEUECUMBER_CATALOG_FILE"]).write_text(json.dumps(catalog))
        command(BIN, "db", "migrate", env=runtime)
        ch = channel(env, nodes["east"][0])
        control = channel(env, nodes["west"][0])
        with process(runtime, tmp_path / "reader.log"):
            add(db, plan, "east", config=config(wrong))
            add(db, plan, "west", config=config(west))
            wait_for(lambda: status(db, "east")["state"] == "FAILED")
            assert status(db, "east")["error_kind"] == "tls"
            (tmp_path / "second.json").write_text(
                json.dumps({"username": "lab", "password": "denied"}),
            )
            add(db, plan, "east", config=config(good, "two"))
            wait_for(lambda: status(db, "east")["state"] == "FAILED")
            assert status(db, "east")["error_kind"] == "authentication"
            (tmp_path / "second.json").write_bytes(
                (tmp_path / "secret.json").read_bytes(),
            )
            key = str(uuid4())
            first = change(db, "east", "restart", request_id=key)
            wait_for(
                lambda: status(db, "east")["applied_revision"] == first["revision"],
            )
            assert first == change(db, "east", "restart", request_id=key)
            add(db, hold, "east", version="hold", config=config(good, "two"))
            wait_for(lambda: status(db, "east")["applied_revision"] == 4)
            publish(ch, b"invalid")
            wait_for(lambda: status(db, "east")["state"] == "FAILED")
            wait_for(lambda: queue_count(ch) == 1)
            time.sleep(0.8)
            assert counters(db) == {"east": 1, "west": 1}
            start(db, "resource/west/r-7")
            publish(control, event("live"))
            wait_for(lambda: count(db) == 1)
            add(db, plan, "east", config=config(good, "two"))
            wait_for(lambda: queue_count(ch, "resource.events.dead") == 1)
            assert queue_count(ch) == 0
        ch.connection.close()
        control.connection.close()
