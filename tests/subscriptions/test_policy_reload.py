# SPDX-FileCopyrightText: Queuecumber contributors

"""QC-02. Versioned worker-local grants and durable journal fences."""

import json
import socket
import time
from contextlib import contextmanager
from pathlib import Path
from threading import Event, Thread

import psycopg
import pytest
from sqlalchemy.ext.asyncio import create_async_engine

from queuecumber import Client
from queuecumber.subscriptions import RabbitMQ, SecretRef
from tests.subscriptions.lab import (
    BIN,
    SCOPE,
    add,
    binding,
    brokers,
    change,
    channel,
    command,
    config,
    connect,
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


def install(path, version, bindings):
    """Replace one complete private file atomically."""
    staged = path.with_suffix(".tmp")
    staged.write_text(json.dumps({"version": version, "bindings": bindings}))
    staged.replace(path)


def policy(env, *args: str | Path, check=True):
    """Run the operator CLI with an independent database connection."""
    out = command(BIN, "subscriptions", *args, env=env, check=check)
    return json.loads(out)


def request(env, path, *ids: str, check=True):
    return policy(env, "policy-request", path, *ids, check=check)


def report(env, *ids: str):
    return policy(env, "policy-status", *ids)


def test_qc02_operator_boundary(tmp_path):
    with database() as env, connect(env) as db:
        path = tmp_path / "policy.json"
        entry = SCOPE | {"versions": {"one": "/private/file"}, "allow_plain": True}
        install(path, 1, [entry])
        assert request(env, path, "r1", "r2")["ok"]
        assert request(env, path, "r1", "r2")["ok"]
        result = report(env, "r1", "r2", "missing")
        assert not result["complete"]
        assert all(not x["confirmed"] for x in result["replicas"])
        assert "/private" not in str(result)
        assert "/private" not in str(
            db.execute("select * from subscription_policies").fetchall(),
        )
        install(path, 1, [entry | {"wait_ms": 3}])
        assert request(env, path, "r1", check=False)["error"] == "version_conflict"
        install(path, 3, [entry, entry])
        assert request(env, path, "r1", check=False)["error"] == "invalid_policy"
        install(path, 2, [entry])
        assert request(env, path, "r2")["ok"]
        install(path, 1, [entry])
        assert request(env, path, "r2", check=False)["error"] == "stale_version"
        stale = worker_env(env, tmp_path, [entry], version=1)
        stale["QUEUECUMBER_SUBSCRIPTION_REPLICA"] = "r2"
        with process(stale, tmp_path / "restart.log") as reader:
            assert reader.wait(timeout=10) != 0
        assert not report(env, "r2")["complete"]
        assert db.execute(
            "select count(*) from subscription_capabilities",
        ).fetchone() == (0,)
        unavailable = env | {"QUEUECUMBER_LISTEN_DSN": "postgresql://localhost:1/db"}
        assert (
            request(unavailable, path, "r1", check=False)["error"]
            == "journal_unavailable"
        )
        with pytest.raises(AssertionError, match="Registration failed"):
            register(db, manifest(env)["subscriptions"][0])
        db.execute(command(BIN, "db", "sql", "roles", env=env))
        for role in ("qc_subscription_admin", "qc_worker"):
            db.execute(
                psycopg.sql.SQL("set role {}").format(psycopg.sql.Identifier(role)),
            )
            with pytest.raises(psycopg.errors.InsufficientPrivilege):
                db.execute("select subscription_policy_request(array['r1'], '{}')")
            with pytest.raises(psycopg.errors.InsufficientPrivilege):
                db.execute("select subscription_worker_v17('register', '{}')")
            db.execute("reset role")
        db.execute("set role qc_policy_operator")
        assert db.execute("select subscription_policy_status(array['r2'])").fetchone()[
            0
        ]["ok"]
        db.execute("reset role")
        db.execute("create role qc_untrusted")
        db.execute("grant usage on schema queuecumber to qc_untrusted")
        db.execute("set role qc_untrusted")
        for sql in (
            "select subscription_policy_request(array['r1'], '{}')",
            "select subscription_worker_v17('register', '{}')",
            "select * from subscription_policies",
        ):
            with pytest.raises(psycopg.errors.InsufficientPrivilege):
                db.execute(sql)


def runtime(env, root, name, entries):
    folder = root / name
    folder.mkdir()
    result = worker_env(env, folder, entries, version=1)
    result["QUEUECUMBER_SUBSCRIPTION_REPLICA"] = name
    with socket.socket() as sock:
        sock.bind(("127.0.0.1", 0))
        port = sock.getsockname()[1]
    result["QUEUECUMBER_HTTP"] = f"127.0.0.1:{port}"
    assert request(env, Path(result["QUEUECUMBER_SUBSCRIPTION_POLICY"]), name)["ok"]
    return result


@pytest.fixture
def live_reader(tmp_path):
    with database() as env, connect(env) as db, brokers(env, tmp_path) as nodes:
        east, west = prepare(env, nodes, tmp_path)
        east["targets"].append("resources.wait.v2")
        east["start_targets"] = ["imports.v1", "other.v1"]
        ch = channel(env, nodes["east"][0])
        a = runtime(env, tmp_path, "a", [east])
        # Only a policy containing a provider needs to import this module.
        (tmp_path / "slow_provider.py").write_text(
            "import time\ntime.sleep(4)\nfrom resources import app\n",
        )
        a["PYTHONPATH"] = f"{tmp_path}:" + a["PYTHONPATH"]
        a["QUEUECUMBER_APP"] = "slow_provider:app"

        def consumers():
            return ch.queue_declare(
                "resource.events",
                passive=True,
            ).method.consumer_count

        try:
            with process(a, tmp_path / "worker.log"):
                wait_for(lambda: report(env, "a")["complete"])
                plan = manifest(env)["subscriptions"][0]
                add(db, plan, "east", config=config(east))
                wait_for(lambda: status(db, "east")["state"] == "RUNNING")
                assert consumers() == 1
                yield (
                    env,
                    db,
                    Path(a["QUEUECUMBER_SUBSCRIPTION_POLICY"]),
                    east,
                    west,
                    consumers,
                )
        finally:
            ch.connection.close()


def test_qc02_keep_reader_on_additive_policy(live_reader):
    env, db, local, east, west, consumers = live_reader
    before = status(db, "east")
    staged = local.with_name("staged.json")

    def unchanged():
        after = status(db, "east")
        assert after["state"] == "RUNNING"
        assert consumers() == 1
        for field in ("owner", "epoch", "connected_at", "reconnects"):
            assert before[field] == after[field]

    def check_targets(expected):
        scope = db.execute(
            "select scopes->0 from subscription_capabilities",
        ).fetchone()[0]
        for field in ("targets", "start_targets"):
            assert set(scope[field]) == set(expected[field])

    reordered = east | {
        "targets": east["targets"][::-1],
        "start_targets": east["start_targets"][::-1],
    }
    expanded = east | {
        "targets": [*east["targets"], "another"],
        "start_targets": [*east["start_targets"], "new.v1"],
    }
    for version, entry in enumerate((reordered, expanded), 2):
        install(staged, version, [entry, west])
        assert request(env, staged, "a")["ok"]
        unchanged()
        check_targets(east)
        staged.replace(local)
        wait_for(lambda: report(env, "a")["complete"])
        unchanged()
        check_targets(entry)
    # Losing a target must still fence the old token at request commit.
    install(staged, 4, [expanded | {"targets": east["targets"]}, west])
    assert request(env, staged, "a")["ok"]
    assert status(db, "east")["error_kind"] == "awaiting_owner"
    wait_for(lambda: consumers() == 0)


def test_qc02_slow_rejected_provider_allows_resume(live_reader):
    env, db, local, east, west, consumers = live_reader
    slow = west | {"provider": "application", "versions": ["one"]}
    install(local, 2, [east, slow])
    wait_for(lambda: report(env, "a")["replicas"][0]["error"] == "provider_unavailable")
    change(db, "east", "pause")
    wait_for(lambda: consumers() == 0)
    change(db, "east", "resume")
    wait_for(lambda: status(db, "east")["state"] == "RUNNING" and consumers() == 1, 15)
    assert report(env, "a")["replicas"][0]["applied"] == 1
    install(local, 1, [east])
    wait_for(lambda: report(env, "a")["complete"])


def accepted(runtime, name="accepted"):
    port = int(runtime["QUEUECUMBER_HTTP"].split(":")[-1])
    metrics = http_get(port, "/metrics")[1]
    return int(
        next(
            line.split()[-1]
            for line in metrics.splitlines()
            if line.startswith(f"queuecumber_subscription_{name}_total{{")
        ),
    )


def message(key):
    return {"kind": "import", "id": key, "object_id": "target"}


@contextmanager
def control_flow(env, port, db, runtime):
    """Use a separate connection and observe the actual ACK counter."""
    stop = Event()
    sent = []

    def continuous():
        stream = channel(env, port)
        try:
            while not stop.wait(0.25):
                publish(stream, message(f"control-{len(sent)}"))
                sent.append(time.monotonic())
        finally:
            stream.connection.close()

    thread = Thread(target=continuous, daemon=True)
    thread.start()
    original = status(db, "east")

    def progress():
        previous = accepted(runtime)
        wait_for(lambda: accepted(runtime) > previous, 5)
        current = status(db, "east")
        for field in ("owner", "epoch", "connected_at", "reconnects"):
            assert original[field] == current[field]

    try:
        progress()
        yield progress
    finally:
        stop.set()
        thread.join(timeout=5)
        assert not thread.is_alive()
    wait_for(lambda: accepted(runtime, "started") == len(sent))
    wait_for(lambda: accepted(runtime) == len(sent) + 1)
    print(f"control starts={len(sent)} ACKs={accepted(runtime)}")  # noqa: T201


def rollout(env, runtime, version, bindings):
    local = Path(runtime["QUEUECUMBER_SUBSCRIPTION_POLICY"])
    name = runtime["QUEUECUMBER_SUBSCRIPTION_REPLICA"]
    proposed = local.with_name("proposal.json")
    install(proposed, version, bindings)
    assert request(env, proposed, name)["ok"]
    proposed.replace(local)


def confirmed(env):
    return report(env, "a", "b")["complete"]


def connection(entry, version="one"):
    return RabbitMQ.Connection(
        **entry["endpoint"],
        credentials=SecretRef(entry["secret_id"], version=version),
    )


async def test_qc02_live_policies_and_revocation(tmp_path, monkeypatch):
    monkeypatch.syspath_prepend(str(Path(__file__).with_name("fixtures")))
    import event_imports as ops

    with (
        database(migrate=False) as env,
        connect(env) as db,
        brokers(env, tmp_path) as nodes,
    ):
        env["QUEUECUMBER_APP"] = "event_imports:app"
        command(BIN, "db", "migrate", env=env)
        grants = {
            "targets": ["imports.v1"],
            "start_targets": ["imports.v1", "other.v1"],
        }
        east, west = [item | grants for item in prepare(env, nodes, tmp_path)]
        secure = binding("west", nodes["west"][1], tmp_path, tls=True) | grants
        rotated = secure | {
            "secret_id": "next",
            "versions": {"two": west["versions"]["two"]},
        }
        channel(env, nodes["east"][0]).connection.close()
        ch = channel(env, nodes["west"][0])
        engine = create_async_engine(
            env["QUEUECUMBER_DSN"].replace("postgresql:", "postgresql+psycopg:"),
        )
        client = Client(ops.app, "cloud", "test", engine, authorize=lambda *_: True)
        api = client.subscriptions

        async def ready(item, version="one"):
            return (
                await api.validate(
                    item["id"],
                    subscription=ops.events,
                    connection=connection(item, version),
                )
            ).ready

        async def attach(item, version="one"):
            assert await ready(item, version)
            result = await api.upsert(
                item["id"],
                subscription=ops.events,
                connection=connection(item, version),
            )
            await api.wait_running(item["id"], revision=result.revision, timeout=18)

        # A separate login lets us partition just B from PostgreSQL.
        db.execute(command(BIN, "db", "sql", "roles", env=env))
        db.execute("create role qc_partition login in role qc_worker")
        db.execute(
            "select set_config('qc.test_password',%s,false)",
            (env["POSTGRES_PASSWORD"],),
        )
        db.execute("""do $$begin execute format('alter role qc_partition password %L',
                        current_setting('qc.test_password'));end$$""")
        a = runtime(env, tmp_path, "a", [east])
        b = runtime(env, tmp_path, "b", []) | {
            "QC_TEST": "1",
            "QC_SUB_FAULT_DIR": str(tmp_path),
        }
        for name in ("QUEUECUMBER_DSN", "QUEUECUMBER_LISTEN_DSN"):
            b[name] = b[name].replace("://postgres:", "://qc_partition:")
        log = tmp_path / "b.log"
        try:
            with process(a, tmp_path / "a.log") as one, process(b, log) as two:
                wait_for(lambda: confirmed(env))
                await attach(east)
                with control_flow(env, nodes["east"][0], db, a) as progress:
                    assert not await ready(west)
                    rollout(env, a, 2, [east])
                    lost = tmp_path / "lose_policy_reply"
                    lost.touch()
                    rollout(env, b, 2, [west])
                    wait_for(
                        lambda: db.execute(
                            "select installed=2 from subscription_policies "
                            "where replica='b'",
                        ).fetchone()[0],
                    )
                    assert not confirmed(env)
                    progress()
                    lost.unlink()
                    wait_for(lambda: confirmed(env))
                    await attach(west)
                    publish(ch, message("added"))
                    wait_for(lambda: accepted(b) == 1)
                    assert not await ready(secure)
                    rollout(env, b, 3, [secure, west])
                    wait_for(lambda: confirmed(env))
                    await attach(secure)
                    assert not await ready(rotated, "two")
                    both = secure | {"secret_id": "next"}
                    rollout(env, b, 4, [secure, both])
                    wait_for(lambda: confirmed(env))
                    await attach(both)
                    await attach(rotated, "two")
                    rollout(env, b, 5, [rotated])
                    wait_for(lambda: confirmed(env))
                    before = status(db, "west")
                    local = Path(b["QUEUECUMBER_SUBSCRIPTION_POLICY"])
                    assert not request(env, local, "b")["changed"]
                    assert not await ready(secure)
                    for version, entries, error in [
                        (4, [rotated], "stale_version"),
                        (5, [west], "version_conflict"),
                        (6, [west, west], "invalid_policy"),
                    ]:
                        install(local, version, entries)
                        wait_for(
                            lambda error=error: (
                                report(env, "b")["replicas"][0]["error"] == error
                            ),
                        )
                        assert not await ready(west)
                        assert (
                            status(db, "west")["connected_at"] == before["connected_at"]
                        )
                        progress()
                    install(local, 5, [rotated])
                    wait_for(lambda: confirmed(env))
                    publish(ch, message("rotated"))
                    wait_for(lambda: accepted(b) == 2)
                    assert status(db, "west")["connected_at"] == before["connected_at"]
                    stand = (env, db, b, ch, rotated)
                    check_partition(stand, progress)
                    recipient = await client.start(
                        ops.handle,
                        ops.Created("west", "target"),
                        workflow_id="not-running",
                    )
                    check_boundaries(
                        stand,
                        progress,
                        tmp_path,
                        recipient.run_id,
                        (a, east),
                    )
                    paused = await api.pause("west")
                    rollout(env, a, 4, [east, rotated])
                    wait_for(lambda: confirmed(env))
                    assert status(db, "west")["desired_state"] == "PAUSED"
                    assert status(db, "west")["revision"] == paused.revision
                    assert one.poll() is None
                    assert two.poll() is None
                    assert "/private" not in log.read_text()
                    progress()
        finally:
            ch.connection.close()
            await client.aclose()
            await engine.dispose()


def token(db):
    return db.execute(
        "select subscription_token(o) from subscription_owners o where id='west'",
    ).fetchone()[0]


def starts(db, key):
    return db.execute(
        "select count(*) from request_keys where request->>'source'='west' "
        "and request->'input'->>'object_id'=%s",
        (key,),
    ).fetchone()[0]


def check_partition(stand, progress):
    env, db, b, ch, rotated = stand
    old = token(db)
    local = Path(b["QUEUECUMBER_SUBSCRIPTION_POLICY"])
    revoked = local.with_name("revoked.json")
    install(revoked, 6, [])
    db.execute("alter role qc_partition nologin")
    db.execute(
        "select pg_terminate_backend(pid) from pg_stat_activity "
        "where usename='qc_partition'",
    )
    try:
        assert request(env, revoked, "b")["ok"]
        partial = report(env, "a", "b")
        assert not partial["complete"]
        assert partial["replicas"][0]["confirmed"]
        assert partial["replicas"][1]["applied"] == 5
        assert status(db, "west")["error_kind"] == "awaiting_owner"
        assert not worker(db, "renew", old["session"], tokens=[old])
        assert send(db, old, {"outcome": "start"}) == "fenced"
        publish(ch, message("isolated") | {"object_id": "isolated"})
        progress()
    finally:
        db.execute("alter role qc_partition login")
    wait_for(lambda: queue_count(ch) == 1)
    assert starts(db, "isolated") == 0
    assert not confirmed(env)
    revoked.replace(local)
    wait_for(lambda: confirmed(env))
    rollout(env, b, 7, [rotated])
    wait_for(lambda: starts(db, "isolated") == 1)
    assert token(db)["assignment_id"] != old["assignment_id"]
    progress()


def check_boundaries(stand, progress, root, run, replacement):
    env, db, b, ch, rotated = stand
    version = 7
    log = root / "b.log"
    barrier = root / "before_ack"
    for index, kind in enumerate(("import", "notify"), 1):
        for after in (False, True):
            key = f"{kind}-{after}"
            item = message(key) | {"kind": kind, "object_id": key}

            def records(kind=kind, key=key):
                if kind == "import":
                    return starts(db, key)
                return db.execute(
                    "select count(*) from signals where run_id=%s",
                    (run,),
                ).fetchone()[0]

            initial = records()
            previous = accepted(b)
            version += 1
            old = token(db)
            if after:
                barrier.touch()
                publish(ch, item)
                wait_for(
                    lambda index=index: (
                        log.read_text().count("commit barrier") >= index
                    ),
                )
                assert records() == initial + 1
                rollout(env, b, version, [])
                wait_for(lambda: queue_count(ch) == 1)
                barrier.unlink()
            else:
                # Hold the revocation transaction open until the real reader
                # reaches the capability lock, then let its dispatch continue.
                path = root / "revoke.json"
                install(path, version, [])
                assert request(env, path, "stage")["ok"]
                with connect(env) as observer, db.transaction():
                    db.execute("""select subscription_policy_request(array['b'],
                        jsonb_build_object('version',requested,'digest',digest,'scopes',scopes))
                        from subscription_policies where replica='stage'""")
                    publish(ch, item)
                    wait_for(
                        lambda: observer.execute("""select 1 from pg_stat_activity
                        where wait_event_type='Lock'
                        and application_name='qc-sub-dispatch'
                        and query like '%subscription_dispatch%'
                        and pid<>pg_backend_pid()""").fetchone(),
                        2,
                    )
                path.replace(Path(b["QUEUECUMBER_SUBSCRIPTION_POLICY"]))
                wait_for(lambda: queue_count(ch) == 1)
                assert records() == initial
            assert send(db, old, {"outcome": "signal"}) == "fenced"
            assert accepted(b) == previous
            version += 1
            if kind == "notify" and after:
                # Take over on a different session. Both the control stream and
                # this redelivered signal now settle on A.
                a, east = replacement
                rollout(env, a, 3, [rotated, east])
                wait_for(lambda: status(db, "west")["state"] == "RUNNING")
                assert token(db)["session"] != old["session"]
                wait_for(lambda: queue_count(ch) == 0)
                wait_for(lambda a=a: accepted(a) > accepted(a, "started"))
            else:
                rollout(env, b, version, [rotated])
                wait_for(lambda previous=previous: accepted(b) == previous + 1)
            assert records() == initial + 1
            assert queue_count(ch, "resource.events.dead") == 0
            progress()
