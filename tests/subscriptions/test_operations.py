# SPDX-FileCopyrightText: Queuecumber contributors

"""Lifecycle and upgrade tests with the original 0.7.2 and proposed Linux binaries."""

import json
import shutil
import socket
import time
from contextlib import contextmanager
from pathlib import Path
from uuid import uuid4

import psycopg
import pytest
from psycopg.types.json import Jsonb

from tests.subscriptions.lab import (
    APP,
    BIN,
    brokers,
    channel,
    command,
    connect,
    database,
    docker,
    manifest,
    process,
    wait_for,
    worker_env,
)
from tests.subscriptions.test_brokers import (
    binding,
    change,
    config,
    count,
    event,
    prepare,
    publish,
    status,
)
from tests.subscriptions.test_registry import add, start


def call(db, op, **kwargs):
    return db.execute("select runtime(%s,%s)", (op, Jsonb(kwargs))).fetchone()[0]


def test_ac12_ac22_notifications(tmp_path: Path) -> None:
    with database() as env, connect(env) as db, brokers(env, tmp_path) as nodes:
        ch = channel(env, nodes["east"][0])
        entry = prepare(env, nodes, tmp_path)[0]
        plan = manifest(env)["subscriptions"][0]
        root = tmp_path / "faults"
        root.mkdir()
        (root / "suppress").touch()
        runtime = worker_env(env, tmp_path, [entry]) | {
            "QC_TEST": "1",
            "QC_TEST_ROOT": str(root),
        }
        log = tmp_path / "worker.log"
        with process(runtime, log) as task:
            wait_for(lambda: count(db, "subscription_capabilities"))
            add(db, plan, "east", config=config(entry))
            wait_for(lambda: status(db, "east")["state"] == "RUNNING")
            (root / "disconnect").touch()
            db.execute(
                "select pg_terminate_backend(pid) from pg_stat_activity "
                "where query like 'LISTEN qc_%' and pid<>pg_backend_pid()",
            )
            change(db, "east", "remove")
            wait_for(
                lambda: (
                    ch.queue_declare(
                        "resource.events",
                        passive=True,
                    ).method.consumer_count
                    == 0
                ),
            )
            (root / "disconnect").unlink()
            (root / "suppress").unlink()
            add(db, plan, "east", config=config(entry))
            wait_for(lambda: status(db, "east")["state"] == "RUNNING")
            owner = status(db, "east")["owner"]
            assert call(db, "drain", session=owner, generation=1) == "DRAINING"
            task.terminate()
            task.wait(timeout=8)
            assert task.returncode == 0
            assert db.execute(
                "select mode from worker_sessions where id=%s",
                (owner,),
            ).fetchone() == ("DRAINED",)
            assert db.execute(
                "select count(*) from subscription_owners where session_id=%s",
                (owner,),
            ).fetchone() == (0,)
        ch.connection.close()


def test_ac12_ac22_missed_release(tmp_path: Path) -> None:
    """A graceful drain must transfer a reader even if B loses every NOTIFY."""
    with database() as env, connect(env) as db, brokers(env, tmp_path) as nodes:
        ch = channel(env, nodes["east"][0])
        entry = prepare(env, nodes, tmp_path)[0]
        plan = manifest(env)["subscriptions"][0]
        runtime = worker_env(env, tmp_path, [entry])
        add(db, plan, "east", config=config(entry))
        with process(runtime, tmp_path / "a.log") as first:
            wait_for(lambda: status(db, "east")["state"] == "RUNNING")
            original = status(db, "east")
            run = start(db, "resource/east/r-7")
            (tmp_path / "suppress").touch()
            quiet = runtime | {"QC_TEST": "1", "QC_TEST_ROOT": str(tmp_path)}
            db.execute("select public.pg_stat_statements_reset()")
            with process(quiet, tmp_path / "b.log"):
                wait_for(lambda: count(db, "subscription_capabilities") == 2)
                # Let B observe the initial registry hint as well as LISTEN.
                # Otherwise its startup reconciliation can mask a lost release.
                wait_for(
                    lambda: db.execute(
                        "select 1 from public.pg_stat_statements where calls>=6 "
                        "and query like 'select %subscription_snapshot()'",
                    ).fetchone(),
                )
                wait_for(
                    lambda: db.execute(
                        "select 1 from public.pg_stat_statements where calls>0 "
                        "and query ilike '%select y.* from subscriptions y%'",
                    ).fetchone(),
                )
                assert (
                    call(
                        db,
                        "drain",
                        session=original["owner"],
                        generation=1,
                    )
                    == "DRAINING"
                )
                first.terminate()
                assert first.wait(timeout=8) == 0
                publish(ch, event("after-drain"))
                wait_for(
                    lambda: db.execute(
                        "select 1 from signals where run_id=%s",
                        (run,),
                    ).fetchone(),
                    14,
                )
                current = status(db, "east")
                assert current["owner"] != original["owner"]
                assert current["revision"] == original["revision"]
                assert current["state"] == "RUNNING"
                assert count(db) == 1
        ch.connection.close()


def http_get(port, path):
    from http.client import HTTPConnection

    conn = HTTPConnection("127.0.0.1", port, timeout=1)
    try:
        conn.request("GET", path)
        response = conn.getresponse()
        return response.status, response.read().decode()
    finally:
        conn.close()


def test_ac12_ac13_skipped_claim(tmp_path: Path) -> None:
    """Unlocking an unowned assignment does not emit a notification."""
    with database() as env, connect(env) as db, brokers(env, tmp_path) as nodes:
        ch = channel(env, nodes["east"][0])
        entry = prepare(env, nodes, tmp_path)[0]
        add(db, manifest(env)["subscriptions"][0], "east", config=config(entry))
        with socket.socket() as sock:
            sock.bind(("127.0.0.1", 0))
            port = sock.getsockname()[1]
        runtime = worker_env(env, tmp_path, [entry]) | {
            "QUEUECUMBER_HTTP": f"127.0.0.1:{port}",
        }
        gauge = "queuecumber_subscription_awaiting_owner "
        with connect(env) as other:
            other.execute("begin")
            other.execute("select 1 from subscription_owners for update")
            with process(runtime, tmp_path / "skipped.log"):
                wait_for(
                    lambda: db.execute(
                        "select 1 from public.pg_stat_statements where calls>=3 "
                        "and query like 'select %subscription_snapshot()'",
                    ).fetchone(),
                )
                assert status(db, "east")["error_kind"] == "awaiting_owner"
                assert gauge + "1\n" in http_get(port, "/metrics")[1]
                other.execute("rollback")
                wait_for(lambda: status(db, "east")["state"] == "RUNNING", 14)
                wait_for(lambda: gauge + "0\n" in http_get(port, "/metrics")[1], 6)
        ch.connection.close()


def test_ac13_ac21_rotation_between_replicas(tmp_path: Path) -> None:
    with database() as env, connect(env) as db, brokers(env, tmp_path) as nodes:
        ch = channel(env, nodes["east"][0])
        plan = manifest(env)["subscriptions"][0]
        entry = prepare(env, nodes, tmp_path)[0]

        def replica(version):
            folder = tmp_path / version
            folder.mkdir()
            specific = entry | {"versions": {version: entry["versions"][version]}}
            return process(worker_env(env, folder, [specific]), folder / "reader.log")

        add(db, plan, "east", config=config(entry), generation=1)
        with replica("one"):
            wait_for(lambda: status(db, "east")["state"] == "RUNNING")
            old = status(db, "east")["owner"]
            with replica("two"):
                wait_for(lambda: count(db, "subscription_capabilities") == 2)
                run = start(db, "resource/east/r-7")
                add(db, plan, "east", config=config(entry, "two"), generation=2)
                wait_for(
                    lambda: (
                        status(db, "east")["state"] == "FAILED"
                        or status(db, "east")["applied_revision"] == 2
                    ),
                    16,
                )
                current = status(db, "east")
                assert current["state"] == "RUNNING", current["error_kind"]
                assert current["owner"] != old
                publish(ch, event("after-rotation"))
                wait_for(
                    lambda: db.execute(
                        "select 1 from signals where run_id=%s",
                        (run,),
                    ).fetchone(),
                )
                for (scopes,) in db.execute(
                    "select scopes from subscription_capabilities",
                ):
                    assert str(tmp_path) not in json.dumps(scopes)
                    assert scopes[0]["versions"] in (["one"], ["two"])
        ch.connection.close()


def test_ac22_stalled_connect(tmp_path: Path) -> None:
    with database() as env, connect(env) as db, socket.socket() as sock:
        sock.bind(("127.0.0.1", 0))
        sock.listen()
        sock.settimeout(12)
        entry = binding("east", sock.getsockname()[1], tmp_path)
        (tmp_path / "secret.json").write_text(
            json.dumps({"username": "lab", "password": "dummy"}),
        )
        add(db, manifest(env)["subscriptions"][0], "east", config=config(entry))
        runtime = worker_env(env, tmp_path, [entry]) | {
            "QUEUECUMBER_TERMINATION_MS": "1500",
        }
        with (
            process(runtime, tmp_path / "worker.log") as task,
            sock.accept()[0] as peer,
        ):
            assert peer.recv(8).startswith(b"AMQP")
            begin = time.monotonic()
            task.terminate()
            assert task.wait(timeout=2.5) == 0
            assert time.monotonic() - begin < 2.5


def test_ac22_ac23_journal_partition(tmp_path: Path) -> None:
    with database() as env, connect(env) as db, brokers(env, tmp_path) as nodes:
        ch = channel(env, nodes["east"][0])
        entry = prepare(env, nodes, tmp_path)[0]
        plan = manifest(env)["subscriptions"][0]
        add(db, plan, "east", config=config(entry))
        runtime = worker_env(env, tmp_path, [entry])
        first = tmp_path / "owner.log"
        run = start(db, "resource/east/r-7")
        with process(runtime | {"QUEUECUMBER_TERMINATION_MS": "1800"}, first) as task:
            wait_for(lambda: status(db, "east")["state"] == "RUNNING")
            until = time.monotonic() + 44
            docker("pause", env["QC_DB_NAME"])
            try:
                publish(ch, event("partition"))
                time.sleep(0.15)
                started = time.monotonic()
                task.terminate()
                assert task.wait(timeout=2.8) != 0
                assert time.monotonic() - started <= 2.8
                assert "DRAINED" not in first.read_text()
            finally:
                docker("unpause", env["QC_DB_NAME"])
        old = status(db, "east")["owner"]
        with process(runtime, tmp_path / "replacement.log"):
            wait_for(
                lambda: (
                    status(db, "east")["state"] == "RUNNING"
                    and status(db, "east")["owner"] != old
                ),
                44,
            )
            assert time.monotonic() < until
            wait_for(
                lambda: (
                    db.execute(
                        "select count(*) from signals where run_id=%s",
                        (run,),
                    ).fetchone()
                    == (1,)
                ),
            )
            assert count(db, "signal_receipts") == 1
        ch.connection.close()


@contextmanager
def linux(env, path, image, *, migrate=False):
    """Run in the journal's isolated network namespace with no host ports."""
    local = env.copy()
    dsn = local["QUEUECUMBER_DSN"].split("@")[0] + "@127.0.0.1:5432/postgres"
    local.update(
        QUEUECUMBER_DSN=dsn,
        QUEUECUMBER_LISTEN_DSN=dsn,
        QUEUECUMBER_HTTP="127.0.0.1:0",
        QUEUECUMBER_POOLS='{"workflow":1}',
    )
    if image == "native":
        local.update(
            QUEUECUMBER_SUBSCRIPTION_POLICY="/lab/policy",
            QUEUECUMBER_CATALOG_FILE="/lab/catalog",
        )
    flags = [
        "--network",
        "container:" + env["QC_DB_NAME"],
        "-v",
        f"{path}:/lab:ro",
        "-w",
        "/lab",
        *(
            v
            for k in local
            if k.startswith("QUEUECUMBER_") or k == "QC_DEFINITIONS"
            for v in ("-e", k)
        ),
    ]
    if migrate:
        docker(
            "run",
            "--rm",
            *flags,
            "qc-ms:" + image,
            "queuecumber",
            "db",
            "migrate",
            env=local,
        )
    name = env["QC_DB_NAME"] + uuid4().hex[:8]
    docker("run", "-d", "--name", name, *flags, "qc-ms:" + image, env=local)
    try:
        yield name
    finally:
        docker("stop", "-t", "6", name, check=False)
        docker("rm", name, check=False)


def test_ac24_ac30_upgrade(tmp_path: Path) -> None:
    with database(migrate=False) as env:
        env.update(QUEUECUMBER_APP="workload:app", QC_DEFINITIONS="0")
        tmp_path.chmod(0o755)
        shutil.copy(APP / "workload.py", tmp_path)
        with linux(env, tmp_path, "039e69d", migrate=True), connect(env) as db:
            wait_for(
                lambda: (
                    db.execute(
                        "select count(*) from worker_sessions where ready",
                    ).fetchone()
                    == (1,)
                ),
            )
            assert db.execute(
                "select max(version) from schema_migrations",
            ).fetchone() == (13,)
            old = manifest(env)["handlers"]["inbox"]
            run = str(uuid4())
            req = {
                "namespace": "cloud",
                "tenant": "test",
                "workflow": "inbox",
                "key": run,
                "run": run,
                "input": "x",
                "workflow_id": "q000",
                "registration": old["registration"],
            }
            db.execute("select apply('start',%s)", (Jsonb(req),))
            wait_for(
                lambda: (
                    db.execute(
                        "select status from runs where run_id=%s",
                        (run,),
                    ).fetchone()
                    == ("WAITING",)
                ),
            )
            schema = next(k for k in old["signals"] if ".Update:" in k)
            signal = Jsonb(
                {
                    "namespace": "cloud",
                    "tenant": "test",
                    "id": "legacy",
                    "schema": schema,
                    "workflow_id": "q000",
                    "value": {"value": "old"},
                },
            )
            seq = db.execute("select route_signal(%s)", (signal,)).fetchone()[0]
            assert isinstance(seq, int)
            history = db.execute(
                "select data from history where run_id=%s order by seq",
                (run,),
            ).fetchall()
            docker(
                "exec",
                env["QC_DB_NAME"],
                "pg_dump",
                "-U",
                "postgres",
                "-Fc",
                "-f",
                "/tmp/pre-v14.dump",  # noqa: S108 - Isolated database container.
                "postgres",
            )
            with process(
                env | {"QUEUECUMBER_HTTP": "127.0.0.1:0"},
                tmp_path / "v13.log",
                only=False,
            ):
                wait_for(
                    lambda: (
                        db.execute(
                            "select count(*) from worker_sessions where ready",
                        ).fetchone()
                        == (2,)
                    ),
                )
            env.update(QC_DEFINITIONS="1")
            catalog = manifest(env)
            entry = binding("q000", 5672, tmp_path) | {
                "name": "q000",
                "targets": ["inbox"],
            }
            (tmp_path / "catalog").write_text(json.dumps(catalog))
            (tmp_path / "policy").write_text(json.dumps({"bindings": [entry]}))
            before = worker_env(env, tmp_path, [entry])
            with process(before, tmp_path / "blocked.log") as task:
                assert task.wait(timeout=8) != 0
                assert "upgraded journal" in (tmp_path / "blocked.log").read_text()
            command(BIN, "db", "migrate", env=env)
            assert db.execute(
                "select max(version) from schema_migrations",
            ).fetchone() == (17,)
            assert count(db, "subscription_capabilities") == 0
            plan = catalog["subscriptions"][0]
            assert add(db, plan, "q000", name="q000", config=config(entry))["changed"]
            future = env | {"QUEUECUMBER_BUILD": "002"}
            command(BIN, "db", "migrate", env=future)
            (tmp_path / "catalog").write_text(json.dumps(manifest(future)))
            with linux(future, tmp_path, "native") as node:
                wait_for(lambda: count(db, "subscription_capabilities") == 1)
                assert db.execute(
                    "select slots from worker_sessions where build='002'",
                ).fetchone() == ({},)
                assert "python" not in docker("top", node).lower()
                assert db.execute(
                    "select count(*) from subscription_owners "
                    "where session_id is not null",
                ).fetchone() == (0,)
                with pytest.raises(
                    psycopg.errors.RaiseException,
                    match="no ready compatible capacity",
                ):
                    call(
                        db,
                        "activate",
                        group="cloud",
                        build="002",
                        generation=1,
                        key="cold",
                    )
                with process(
                    future | {"QUEUECUMBER_HTTP": "127.0.0.1:0"},
                    tmp_path / "next.log",
                    only=False,
                ):
                    wait_for(
                        lambda: (
                            db.execute(
                                "select count(*) from worker_sessions "
                                "where ready and build='002' and slots<>'{}'",
                            ).fetchone()
                            == (1,)
                        ),
                    )
                    assert (
                        call(
                            db,
                            "activate",
                            group="cloud",
                            build="002",
                            generation=1,
                            key="next",
                        )
                        == 2
                    )
                    wait_for(lambda: status(db, "q000")["state"] == "FAILED")
                    with linux(env | {"QC_DEFINITIONS": "0"}, tmp_path, "039e69d"):
                        wait_for(
                            lambda: (
                                db.execute(
                                    "select count(*) from worker_sessions "
                                    "where ready and build='001'",
                                ).fetchone()
                                == (1,)
                            ),
                        )
                        with pytest.raises(
                            psycopg.errors.RaiseException,
                            match="no ready subscription capacity",
                        ):
                            call(
                                db,
                                "activate",
                                group="cloud",
                                build="001",
                                generation=2,
                                key="unsafe",
                            )
                        change(db, "q000", "pause")
                        assert (
                            call(
                                db,
                                "activate",
                                group="cloud",
                                build="001",
                                generation=2,
                                key="back",
                            )
                            == 3
                        )
                        assert db.execute(
                            "select route_signal(%s)",
                            (signal,),
                        ).fetchone() == (seq,)
                        assert (
                            db.execute(
                                "select data from history where run_id=%s order by seq",
                                (run,),
                            ).fetchall()
                            == history
                        )
                        assert count(db, "signal_receipts") == 1


def test_ac22_ac27_settling_during_termination(tmp_path: Path) -> None:
    from tests.subscriptions.test_brokers import queue_count

    with database() as env, connect(env) as db, brokers(env, tmp_path) as nodes:
        ch = channel(env, nodes["east"][0])
        entry = prepare(env, nodes, tmp_path)[0]
        add(db, manifest(env)["subscriptions"][0], "east", config=config(entry))
        with socket.socket() as sock:
            sock.bind(("127.0.0.1", 0))
            port = sock.getsockname()[1]
        runtime = worker_env(env, tmp_path, [entry]) | {
            "QUEUECUMBER_HTTP": f"127.0.0.1:{port}",
            "QUEUECUMBER_TERMINATION_MS": "7500",
            "QC_TEST": "1",
            "QC_SUB_FAULT_DIR": str(tmp_path),
        }

        log = tmp_path / "settling.log"
        with process(runtime, log) as worker:
            wait_for(lambda: status(db, "east")["state"] == "RUNNING")
            assert http_get(port, "/readyz")[0] == 200
            start(db, "resource/east/r-7")
            publish(ch, event("ignored", kind="other"))
            publish(ch, b"not-json")
            wait_for(lambda: queue_count(ch, "resource.events.dead") == 1)
            # All blocked SQL and expensive projections must release their credits.
            for _ in range(12):
                publish(ch, b'{"kind":"other","value":[' + b"0," * 60000 + b"0]}")
            barrier = tmp_path / "before_ack"
            barrier.touch()
            publish(ch, event("first"))
            wait_for(lambda: "commit barrier" in log.read_text())
            publish(ch, event("next"))
            code, metrics = http_get(port, "/metrics")
            assert code == 200
            for pool, capacity in (
                ("subscription_control", 1),
                ("subscription_dispatch", 4),
            ):
                assert (
                    f'queuecumber_postgres_pool_capacity{{pool="{pool}"}} {capacity}\n'
                    in metrics
                )
            prefix = "queuecumber_subscription_"
            for name, value in {
                "received": 15,
                "ignored": 13,
                "invalid": 1,
                "rejected": 1,
                "accepted": 0,
            }.items():
                assert f'{prefix}{name}_total{{driver="rabbitmq"}} {value}\n' in metrics
            assert f'{prefix}commit_us_bucket{{le="+Inf"}} 1\n' in metrics
            assert f'{prefix}ack_us_bucket{{le="+Inf"}} 13\n' in metrics
            assert f"{prefix}inflight 1\n" in metrics
            assert (
                f"{prefix}inflight_bytes {len(json.dumps(event('first')).encode())}\n"
                in metrics
            )
            assert f"{prefix}opening 0\n" in metrics
            assert f"{prefix}projecting 0\n" in metrics
            assert "east" not in metrics
            assert env["QC_LAB_PASSWORD"] not in metrics
            started = time.monotonic()
            worker.terminate()
            wait_for(lambda: http_get(port, "/readyz")[0] == 503)
            barrier.unlink()
            assert worker.wait(timeout=8.5) == 0
            assert time.monotonic() - started < 8.5
            assert "DRAINED" in log.read_text()
        assert count(db) == 1
        assert queue_count(ch) == 1
        assert (
            json.loads(ch.basic_get("resource.events", auto_ack=True)[2])["id"]
            == "next"
        )
        ch.connection.close()


def test_ac24_idle_registry_releases_source_connections(tmp_path: Path) -> None:
    with database() as env, connect(env) as db:
        runtime = worker_env(env, tmp_path, [binding("east", 5672, tmp_path)])
        with process(runtime, tmp_path / "empty.log"):
            wait_for(lambda: count(db, "subscription_capabilities") == 1)
            wait_for(
                lambda: (
                    db.execute(
                        "select count(*) from pg_stat_activity "
                        "where application_name like 'qc-sub-%'",
                    ).fetchone()
                    == (0,)
                ),
                5,
            )
            assert count(db, "subscription_owners") == 0


def test_ac22_term_after_registration_commit(tmp_path: Path) -> None:
    """Lose the first scan response after PostgreSQL has made the session visible."""
    with database() as env, connect(env) as db:
        barrier = tmp_path / "registration_response"
        barrier.touch()
        settings = env | {
            "QUEUECUMBER_HTTP": "127.0.0.1:0",
            "QUEUECUMBER_POOLS": '{"workflow":1}',
            "QUEUECUMBER_TERMINATION_MS": "3500",
            "QC_TEST": "1",
            "QC_TEST_ROOT": str(tmp_path),
        }
        log = tmp_path / "initial.log"
        with process(settings, log, only=False) as worker:
            wait_for(lambda: "registration barrier" in log.read_text())
            assert count(db, "worker_sessions") == 1
            worker.terminate()
            time.sleep(0.1)
            barrier.unlink()
            assert worker.wait(timeout=4.5) == 0, log.read_text()[-280:]
        assert db.execute("select mode from worker_sessions").fetchall() == [
            ("DRAINED",),
        ]
