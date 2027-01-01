# SPDX-FileCopyrightText: Queuecumber contributors

"""AC07-AC15. Registry, authorization, generation, leases and writes."""

import json
from pathlib import Path
from uuid import uuid4

import pytest
from psycopg.types.json import Jsonb
from sqlalchemy.ext.asyncio import create_async_engine

from queuecumber import Client
from tests.subscriptions.lab import connect, database, manifest, op


def test_ac07_published() -> None:
    with database() as env, connect(env) as db:
        assert db.execute("select max(version) from schema_migrations").fetchone() == (
            17,
        )
        assert db.execute(
            "select name,version from subscription_catalog",
        ).fetchall() == [("resources", "1")]
        assert db.execute("select count(*) from routes").fetchone() == (1,)
        assert op(db, "list", namespace="cloud", tenant="t", limit=10)["items"] == []


async def test_ac08_vectors(monkeypatch: pytest.MonkeyPatch) -> None:
    with database() as env:
        monkeypatch.syspath_prepend(str(Path(__file__).with_name("fixtures")))
        from resources import app, events

        from queuecumber.subscriptions import RabbitMQ, SecretRef

        engine = create_async_engine(
            env["QUEUECUMBER_DSN"].replace("postgresql:", "postgresql+psycopg:"),
        )
        client = Client(app, "cloud", "test", engine, authorize=lambda *_: True)
        api = client.subscriptions
        for item in json.loads(
            Path("tests/subscriptions/fixtures/registry.json").read_bytes(),
        ):
            args = item["request"]
            action = args.pop("action")
            if action == "upsert":
                ref = SecretRef("test", version=args.pop("credential_version"))
                args.update(
                    subscription=events,
                    connection=RabbitMQ.Connection(host="localhost", credentials=ref),
                )
            exp = item["expect"]
            if "error" in exp:
                with pytest.raises(ValueError, match=r"^$") as caught:
                    await getattr(api, action)("east", **args)
                assert type(caught.value).__name__ == exp["error"]
                continue
            result = await getattr(api, action)("east", **args)
            assert result.revision == exp["revision"]
            assert result.changed is exp["changed"]
            assert result.desired_state == exp["desired_state"]
        await engine.dispose()


async def test_ac07_ac09_atomic(monkeypatch: pytest.MonkeyPatch) -> None:
    import asyncio

    from queuecumber import subscriptions as sub

    with database() as env:
        monkeypatch.syspath_prepend(str(Path(__file__).with_name("fixtures")))
        from resources import app, events

        engine = create_async_engine(
            env["QUEUECUMBER_DSN"].replace("postgresql:", "postgresql+psycopg:"),
        )
        client = Client(app, "cloud", "test", engine, authorize=lambda *_: True)
        api = client.subscriptions
        conn = sub.RabbitMQ.Connection(
            host="localhost",
            credentials=sub.SecretRef("test", version="one"),
        )

        async def put(k: str, **kw):
            return await api.upsert(k, subscription=events, connection=conn, **kw)

        results = await asyncio.gather(*[put("A") for _ in range(6)])
        assert sum(r.changed for r in results) == 1
        race = await asyncio.gather(
            *(
                put("A", metadata={"role": role}, expected_revision=1)
                for role in ["a", "b"]
            ),
            return_exceptions=True,
        )
        assert sum(isinstance(r, sub.RevisionConflict) for r in race) == 1
        for key in "BC":
            await put(key)
        page = await api.list(limit=2, subscription=events)
        assert [x.id for x in page.items] == ["A", "B"]
        assert (await api.list(subscription=events, cursor=page.cursor)).items[
            0
        ].id == "C"
        with pytest.raises(sub.InvalidCursor):
            await api.list(cursor=page.cursor)
        denied = Client(app, "cloud", "test", engine).subscriptions
        with pytest.raises(sub.NotFound):
            await denied.get("A")
        with pytest.raises(PermissionError):
            await denied.list()
        other = Client(
            app,
            "cloud",
            "other",
            engine,
            authorize=lambda *_: True,
        ).subscriptions
        await other.upsert("A", subscription=events, connection=conn)
        with pytest.raises(sub.InvalidCursor):
            await other.list(subscription=events, cursor=page.cursor)
        req = uuid4()
        members = [sub.Instance(key, conn) for key in "BCD"]
        result = await api.sync(subscription=events, instances=members, request_id=req)
        assert (result.created, result.unchanged, result.removed) == (1, 2, 0)
        assert result == await api.sync(
            subscription=events,
            instances=members,
            request_id=req,
        )
        with pytest.raises(sub.RequestConflict):
            await api.pause("A", request_id=req)
        with pytest.raises(sub.RevisionConflict):
            await api.sync(
                subscription=events,
                instances=members,
                remove_missing=True,
                expected_set_revision=page.set_revision,
                request_id=uuid4(),
            )
        with pytest.raises(sub.InvalidConfiguration):
            await api.sync(
                subscription=events,
                instances=members * 2,
                request_id=uuid4(),
            )
        with pytest.raises(sub.RevisionConflict):
            await api.sync(
                subscription=events,
                instances=[
                    sub.Instance("X", conn),
                    sub.Instance("C", conn, expected_revision=0),
                ],
                request_id=uuid4(),
            )
        with pytest.raises(sub.NotFound):
            await api.get("X")
        assert len((await api.list()).items) == 4
        changes = await api.sync(
            subscription=events,
            instances=members,
            request_id=uuid4(),
            remove_missing=True,
            expected_set_revision=result.set_revision,
        )
        assert changes.removed == 1
        assert (await other.get("A")).revision == 1
        assert (await api.pause("B")).changed
        assert not (await api.pause("B")).changed
        assert (await api.resume("B")).changed
        assert (await api.remove("B")).changed
        assert not (await api.remove("B")).changed
        await engine.dispose()


def test_ac10_seal(tmp_path: Path) -> None:
    from tests.subscriptions.lab import BIN, command, environment

    pub = json.loads(
        command(
            BIN,
            "subscriptions",
            "keygen",
            tmp_path / "identity",
            env=environment(),
        ),
    )
    assert pub["recipient"].startswith("age1")
    assert (tmp_path / "identity").stat().st_mode & 0o777 == 0o600


def worker(db, action, session, **kw):
    return db.execute(
        "select subscription_worker(%s,%s)",
        (action, Jsonb({"session": session, **kw})),
    ).fetchone()[0]


ENDPOINT = {
    "host": "localhost",
    "port": 5671,
    "virtual_host": "/",
    "tls_profile": "default",
}
SCOPE = {
    "namespace": "cloud",
    "tenant": "test",
    "name": "resources",
    "id": "*",
    "endpoint": ENDPOINT,
    "secret_id": "test",
    "versions": ["one"],
    "targets": ["resources.wait.v1"],
}


def register(db, plan, **kw):
    session = str(uuid4())
    db.execute(
        "insert into worker_sessions(id,build,active,ready,expires_at,manifest) "
        "select %s,%s,true,true,clock_timestamp()+interval '20s',"
        "jsonb_object_agg(name,registration_id) from catalog",
        (session, kw.get("build", "001")),
    )
    args = {
        "capacity": 10,
        "role": "combined",
        "queue": "default",
        "plans": [plan],
        "build": "001",
        "scopes": [SCOPE],
    } | kw
    args["scopes"] = [dict(scope, index=i) for i, scope in enumerate(args["scopes"])]
    assert worker(db, "register", session, **args)["ok"]
    return session


def add(db, plan, key, **kw):
    cfg = {
        "endpoint": ENDPOINT,
        "credential": {"kind": "ref", "id": "test", "version": "one"},
        "metadata": {},
    }
    req = {
        "namespace": "cloud",
        "tenant": "test",
        "id": key,
        "name": "resources",
        "version": "1",
        "config": cfg,
        "plan": plan,
        "request_id": str(uuid4()),
    }
    return op(db, "upsert", **(req | kw))


def test_ac13_ac30_activation_capacity() -> None:
    """A session is counted once, and only when eligible for some active work."""
    from psycopg.errors import RaiseException

    from tests.subscriptions.lab import BIN, command

    with database() as env, connect(env) as db:
        plan = manifest(env)["subscriptions"][0]
        command(BIN, "db", "migrate", env=env | {"QUEUECUMBER_BUILD": "002"})
        for key in range(100):
            assert add(db, plan, f"source-{key}")["changed"]
        register(db, plan, build="002", capacity=20)
        for wrong in ({"versions": ["two"]}, {"tenant": "other"}):
            register(db, plan, build="002", capacity=100, scopes=[SCOPE | wrong])
        activate = "update deployments set build='002' where namespace='cloud'"
        with pytest.raises(RaiseException, match="no ready subscription capacity"):
            db.execute(activate)
        assert db.execute(
            "select build from deployments where namespace='cloud'",
        ).fetchone() == ("001",)
        for _ in range(4):
            register(db, plan, build="002", capacity=20)
        db.execute(activate)
        assert db.execute(
            "select build from deployments where namespace='cloud'",
        ).fetchone() == ("002",)


def test_ac13_ac26_version_specific_scope() -> None:
    """A wildcard must not broaden an exact binding missing the requested version."""
    with database() as env, connect(env) as db:
        plan = manifest(env)["subscriptions"][0]
        add(db, plan, "A")
        wrong = register(
            db,
            plan,
            scopes=[SCOPE, SCOPE | {"id": "A", "versions": ["two"]}],
        )
        assert worker(db, "claim", wrong) == []
        right = register(db, plan)
        assert worker(db, "claim", right)[0]["token"]["id"] == "A"


def test_ac14_renew_writes_only_due_assignments() -> None:
    with database() as env, connect(env) as db:
        plan = manifest(env)["subscriptions"][0]
        sid = register(db, plan)
        for key in ("fresh", "due", "expired", "revoked"):
            assert add(db, plan, key)["changed"]
        tokens = [r["token"] for r in worker(db, "claim", sid)]
        ids = {t["id"]: t["assignment_id"] for t in tokens}
        assert len(ids) == 4
        db.execute(
            "update subscription_owners set lease_until=clock_timestamp()+"
            "case id when 'due' then interval '12s' else interval '-1s' end "
            "where id in ('due','expired')",
        )
        op(
            db,
            "pause",
            namespace="cloud",
            tenant="test",
            id="revoked",
            request_id=str(uuid4()),
        )

        def leases():
            return dict(db.execute("select id, lease_until from subscription_owners"))

        before = leases()
        expected = {ids["fresh"], ids["due"]}
        assert set(worker(db, "renew", sid, tokens=tokens)) == expected
        after = leases()
        assert {k for k in after if after[k] != before[k]} == {"due"}
        assert after["due"] > before["due"]
        assert set(worker(db, "renew", sid, tokens=tokens)) == expected
        assert leases() == after
        assert worker(db, "renew", sid, tokens=[]) == []
        fresh = next(t for t in tokens if t["id"] == "fresh")
        assert worker(db, "renew", sid, tokens=[fresh | {"epoch": -1}]) == []
        assert worker(db, "renew", sid, tokens=[fresh, fresh]) == [ids["fresh"]]


def test_ac14_renew_rechecks_after_owner_lock() -> None:
    from concurrent.futures import ThreadPoolExecutor

    from tests.subscriptions.lab import wait_for

    with database() as env, connect(env) as db, connect(env) as peer:
        plan = manifest(env)["subscriptions"][0]
        sid = register(db, plan)
        add(db, plan, "east")
        token = worker(db, "claim", sid)[0]["token"]
        with ThreadPoolExecutor(1) as pool:
            peer_pid = peer.info.backend_pid
            with db.transaction():
                db.execute(
                    "update subscription_owners set lease_until=clock_timestamp() "
                    "where id='east'",
                )
                pending = pool.submit(worker, peer, "renew", sid, tokens=[token])
                wait_for(
                    lambda: db.execute(
                        "select pg_backend_pid()=any(pg_blocking_pids(%s))",
                        (peer_pid,),
                    ).fetchone()[0],
                    3,
                )
            assert pending.result(timeout=3) == []
        assert db.execute(
            "select lease_until<=clock_timestamp() from subscription_owners",
        ).fetchone() == (True,)


def test_ac13_ac14_race() -> None:
    from concurrent.futures import ThreadPoolExecutor

    with database() as env, connect(env) as db, connect(env) as second:
        plan = manifest(env)["subscriptions"][0]
        sessions = [register(db, plan) for _ in range(2)]
        assert add(db, plan, "A")["changed"]
        with ThreadPoolExecutor(2) as pool:
            futures = [
                pool.submit(worker, c, "claim", sid)
                for c, sid in zip([db, second], sessions, strict=True)
            ]
            wins = [f.result() for f in futures]
        assert sum(len(items) for items in wins) == 1
        sid = sessions[0 if wins[0] else 1]
        token = (wins[0] or wins[1])[0]["token"]
        for key in ["B", "C"]:
            add(db, plan, key)
        more = worker(db, "claim", sid, known=[token["assignment_id"]])
        assert len(more) == 2
        tokens = [token, *(i["token"] for i in more)]
        db.execute("update subscription_owners set lease_until=now() where id='B'")
        op(
            db,
            "pause",
            namespace="cloud",
            tenant="test",
            id="C",
            request_id=str(uuid4()),
        )
        assert worker(db, "renew", sid, tokens=tokens) == [token["assignment_id"]]
        db.execute("update worker_sessions set expires_at=now() where id=%s", (sid,))
        db.execute(
            "update worker_sessions set expires_at=now()+interval '20s' where id=%s",
            (sid,),
        )
        assert not worker(db, "renew", sid, tokens=[token])
        recovered = worker(db, "claim", next(s for s in sessions if s != sid))
        assert {i["token"]["id"] for i in recovered} == {"A", "B"}
        assert not worker(db, "release", sid, token=token)
        assert not worker(db, "status", sid, token=token, state="RUNNING")


def start(db, address):
    run = str(uuid4())
    registration = db.execute(
        "select registration_id from catalog where name='resources.wait.v1'",
    ).fetchone()[0]
    db.execute(
        "select apply('start',%s)",
        (
            Jsonb(
                {
                    "namespace": "cloud",
                    "tenant": "test",
                    "workflow": "resources.wait.v1",
                    "workflow_id": address,
                    "input": "r-7",
                    "run": run,
                    "key": run,
                    "registration": registration,
                },
            ),
        ),
    )
    return run


def send(db, token, msg):
    return db.execute(
        "select subscription_dispatch(%s,%s)",
        (Jsonb(token), Jsonb(msg)),
    ).fetchone()[0]


def test_ac15_dispatch() -> None:
    from concurrent.futures import ThreadPoolExecutor

    with (
        database() as env,
        connect(env) as db,
        connect(env) as second,
        ThreadPoolExecutor(1) as pool,
    ):
        plan = manifest(env)["subscriptions"][0]
        sid = register(db, plan)
        address = "resource/A/r-7"
        run = start(db, address)
        msg = {
            "signal_id": '["A","evt"]',
            "schema_id": next(iter(plan["schemas"])),
            "payload": {"state": "ready", "resource_id": "r-7"},
            "workflow_id": address,
        }
        for action in ["pause", "remove"]:
            for first in [True, False]:
                add(db, plan, "A")
                op(
                    db,
                    "resume",
                    namespace="cloud",
                    tenant="test",
                    id="A",
                    request_id=str(uuid4()),
                )
                token = worker(db, "claim", sid)[0]["token"]
                assert worker(db, "status", sid, token=token, state="RUNNING")
                mutation = {
                    "namespace": "cloud",
                    "tenant": "test",
                    "id": "A",
                    "request_id": str(uuid4()),
                }
                msg["signal_id"] = f'["A","{action}-{first}"]'
                with db.transaction():
                    if first:
                        assert isinstance(send(db, token, msg), int)
                        assert (
                            send(db, token, msg | {"expected_run_id": str(uuid4())})
                            == "changed"
                        )
                        assert send(db, token, msg | {"payload": {}}) == "conflict"
                        blocked = pool.submit(op, second, action, **mutation)
                    else:
                        assert op(db, action, **mutation)["changed"]
                        blocked = pool.submit(send, second, token, msg)
                    import time

                    time.sleep(0.05)
                    assert not blocked.done()
                if first:
                    assert blocked.result()["changed"]
                else:
                    assert blocked.result() == "fenced"
                assert send(db, token, msg) == "fenced"
                assert db.execute(
                    "select count(*) from signals where run_id=%s and signal_id=%s",
                    (run, msg["signal_id"]),
                ).fetchone() == (int(first),)


def test_ac13_ac26_roles() -> None:
    import psycopg

    from tests.subscriptions.lab import BIN, command

    with database() as env, connect(env) as db:
        plan = manifest(env)["subscriptions"][0]
        db.execute(command(BIN, "db", "sql", "roles", env=env))
        assert not db.execute(
            "select has_function_privilege('public',"
            "'subscription_worker(text,jsonb)','execute')",
        ).fetchone()[0]
        assert add(db, plan, "A")["changed"]
        wrong = register(
            db,
            plan,
            scopes=[SCOPE | {"tenant": "other"}],
        )
        assert worker(db, "claim", wrong) == []
        sid = register(db, plan)
        db.execute("update worker_sessions set active=false where id=%s", (sid,))
        assert not worker(db, "claim", sid)
        db.execute(
            "update worker_sessions set active=true,queue='other' where id=%s",
            (sid,),
        )
        assert not worker(db, "claim", sid)
        db.execute(
            "update worker_sessions set queue='default',build='future' where id=%s",
            (sid,),
        )
        assert not worker(db, "claim", sid)
        db.execute(
            "update worker_sessions set build='001',mode='DRAINING' where id=%s",
            (sid,),
        )
        assert not worker(db, "claim", sid)
        sid = register(db, plan)
        db.execute("set role qc_worker")
        pending = "select awaiting_owner from subscription_snapshot()"
        assert db.execute(pending).fetchone() == (1,)
        assert len(worker(db, "claim", sid)) == 1
        assert db.execute(pending).fetchone() == (0,)
        with pytest.raises(psycopg.errors.InsufficientPrivilege):
            op(db, "list", namespace="cloud", tenant="test")
        with pytest.raises(psycopg.errors.InsufficientPrivilege):
            db.execute("select sealed from subscription_secrets")
        db.execute("reset role")
        db.execute("set role qc_subscription_admin")
        assert op(db, "get", namespace="cloud", tenant="test", id="A")["id"] == "A"
        with pytest.raises(psycopg.errors.InsufficientPrivilege):
            db.execute(pending)
        with pytest.raises(psycopg.errors.InsufficientPrivilege):
            db.execute("select sealed from subscription_secrets")
        with pytest.raises(psycopg.errors.InsufficientPrivilege):
            worker(db, "claim", sid)
        with pytest.raises(psycopg.errors.InsufficientPrivilege):
            db.execute("delete from subscriptions")


@pytest.mark.parametrize("event", ["takeover", "activation"])
@pytest.mark.parametrize("committed", [False, True])
def test_ac15_deployment_race(event: str, *, committed: bool) -> None:
    import time
    from concurrent.futures import ThreadPoolExecutor

    from tests.subscriptions.lab import BIN, command

    with (
        database() as env,
        connect(env) as db,
        connect(env) as other,
        ThreadPoolExecutor(1) as pool,
    ):
        plan = manifest(env)["subscriptions"][0]
        command(BIN, "db", "migrate", env=env | {"QUEUECUMBER_BUILD": "002"})
        add(db, plan, "A")
        old = register(db, plan)
        new = register(db, plan, build="002" if event == "activation" else "001")
        token = worker(db, "claim", old)[0]["token"]
        assert worker(db, "status", old, token=token, state="RUNNING")
        msg = {
            "signal_id": '["A","key"]',
            "schema_id": next(iter(plan["schemas"])),
            "payload": {"state": "ready", "resource_id": "r-7"},
            "run_id": start(db, "address"),
        }

        def revoke(c):
            if event == "activation":
                c.execute("update deployments set build='002' where namespace='cloud'")
            else:
                c.execute("update subscription_owners set lease_until=now()")
                assert worker(c, "claim", new)[0]["token"]["epoch"] == 2

        with db.transaction():
            if committed:
                assert isinstance(send(db, token, msg), int)
                future = pool.submit(revoke, other)
            else:
                revoke(db)
                future = pool.submit(send, other, token, msg)
            time.sleep(0.05)
            assert not future.done()
        assert future.result() == (None if committed else "fenced")
        assert send(db, token, msg) == "fenced"
        assert not worker(db, "status", old, token=token, state="RUNNING")
        assert db.execute("select count(*) from signals").fetchone() == (
            int(committed),
        )


async def test_ac26_deny_before_journal(monkeypatch: pytest.MonkeyPatch) -> None:
    """The service policy can deny one binding even to an authorized operator."""
    from queuecumber import subscriptions as sub

    with database() as env:
        monkeypatch.syspath_prepend(str(Path(__file__).with_name("fixtures")))
        from resources import app, events

        engine = create_async_engine(
            env["QUEUECUMBER_DSN"].replace("postgresql:", "postgresql+psycopg:"),
        )

        def authorize(namespace: str, tenant: str, action: str, target: str) -> bool:
            if (namespace, tenant) != ("cloud", "test"):
                return False
            if action == "subscriptions.connection":
                binding = json.loads(target)
                return (
                    binding["endpoint"]["host"] == "approved"
                    and binding["credential"]["id"] == "mine"
                )
            return action != "subscriptions.remove_missing" and target != "hidden"

        def instance(host="approved", ref_id="mine"):
            return sub.RabbitMQ.Connection(
                host=host,
                credentials=sub.SecretRef(ref_id, version="one"),
            )

        try:
            api = Client(
                app,
                "cloud",
                "test",
                engine,
                authorize=authorize,
            ).subscriptions
            admin = Client(
                app,
                "cloud",
                "test",
                engine,
                authorize=lambda *_: True,
            ).subscriptions
            await admin.upsert("hidden", subscription=events, connection=instance())
            await api.upsert("visible", subscription=events, connection=instance())
            assert [v.id for v in (await api.list()).items] == ["visible"]
            first = await api.list(limit=1)
            assert [v.id for v in first.items] == ["visible"]
            assert first.cursor is None
            with pytest.raises(sub.NotFound):
                await api.get("hidden")
            for conn in [instance("other"), instance(ref_id="other")]:
                with pytest.raises(PermissionError):
                    await api.upsert("visible", subscription=events, connection=conn)
                with pytest.raises(PermissionError):
                    await api.sync(
                        subscription=events,
                        instances=[
                            sub.Instance("partial", instance()),
                            sub.Instance("visible", conn),
                        ],
                        request_id=uuid4(),
                    )
            with pytest.raises(PermissionError):
                await api.sync(
                    subscription=events,
                    instances=[],
                    remove_missing=True,
                    expected_set_revision=2,
                    request_id=uuid4(),
                )
            # A saved management handle must authorize the same scope it sends.
            client = Client(app, "cloud", "other", engine, authorize=authorize)
            other = client.subscriptions
            client.tenant = "test"
            with pytest.raises(PermissionError):
                await other.list()
            with pytest.raises(sub.InvalidConfiguration):
                await admin.sync(
                    subscription=events,
                    instances=[],
                    remove_missing="true",
                    expected_set_revision=2,
                    request_id=uuid4(),
                )
            for connection in (
                instance("amqp://user:password@broker"),
                instance(ref_id=1),
                sub.RabbitMQ.Connection(host="approved", credentials=None),
            ):
                with pytest.raises(sub.InvalidConfiguration):
                    await admin.upsert(
                        "visible",
                        subscription=events,
                        connection=connection,
                    )
            for namespace, tenant in [("other", "test"), ("cloud", "other")]:
                denied = Client(
                    app,
                    namespace,
                    tenant,
                    engine,
                    authorize=authorize,
                ).subscriptions
                with pytest.raises(PermissionError):
                    await denied.list()
                with pytest.raises(sub.NotFound):
                    await denied.get("visible")
                with pytest.raises(PermissionError):
                    await denied.sync(
                        subscription=events,
                        instances=[],
                        request_id=uuid4(),
                    )
            assert [(v.id, v.revision) for v in (await admin.list()).items] == [
                ("hidden", 1),
                ("visible", 1),
            ]
        finally:
            await engine.dispose()


def test_ac26_claim_and_dispatch_use_the_same_binding() -> None:
    with database() as env, connect(env) as db:
        plan = manifest(env)["subscriptions"][0]
        assert add(db, plan, "A")["changed"]
        other_endpoint = SCOPE | {"id": "A", "endpoint": ENDPOINT | {"port": 5672}}
        other_secret = SCOPE | {"id": "A", "secret_id": "other"}
        inline = {**SCOPE, "secret_id": None, "inline": True}
        wrong = register(db, plan, scopes=[other_endpoint, other_secret, inline])
        assert worker(db, "claim", wrong) == []

        restricted = SCOPE | {"id": "A", "targets": ["other.workflow"]}
        sid = register(
            db,
            plan,
            scopes=[SCOPE, other_endpoint, other_secret, restricted],
        )
        (claim,) = worker(db, "claim", sid)
        assert claim["binding"] == 3
        token = claim["token"]
        assert worker(db, "status", sid, token=token, state="RUNNING")
        msg = {
            "signal_id": "event",
            "schema_id": next(iter(plan["schemas"])),
            "payload": {"state": "ready", "resource_id": "r-7"},
            "run_id": start(db, "resource/A/r-7"),
        }
        assert send(db, token, msg) == "denied"
        (plans,) = db.execute(
            "select plans from subscription_capabilities where session_id=%s",
            (sid,),
        ).fetchone()
        assert plans == [{"name": plan["name"], "version": plan["version"]}]


def test_ac26_management_rejects_malformed_endpoints() -> None:
    with database() as env, connect(env) as db:
        plan = manifest(env)["subscriptions"][0]
        db.execute("create temporary table subscriptions (dummy integer)")
        assert add(db, plan, "real")["changed"]
        config = {
            "endpoint": ENDPOINT,
            "credential": {"kind": "ref", "id": "test", "version": "one"},
            "metadata": {},
        }
        for change in (
            {"endpoint": ENDPOINT | {"port": "5671"}},
            {"endpoint": ENDPOINT | {"host": "amqp://user:password@broker"}},
            {"endpoint": ENDPOINT | {"tls_profile": ""}},
            {"credential": {"kind": "ref", "version": "one"}},
            {"credential": {"kind": "ref", "id": "test", "version": {"a": 1}}},
        ):
            assert add(db, plan, "bad", config=config | change) == {
                "error": "InvalidConfiguration",
            }


async def test_ac07_ac08_ac26_wait_running(monkeypatch: pytest.MonkeyPatch) -> None:
    """One pooled connection must serve a waiter and a concurrent writer."""
    import asyncio

    from queuecumber import subscriptions as sub

    with database() as env:
        monkeypatch.syspath_prepend(str(Path(__file__).with_name("fixtures")))
        from resources import app, events

        engine = create_async_engine(
            env["QUEUECUMBER_DSN"].replace("postgresql:", "postgresql+psycopg:"),
            pool_size=1,
            max_overflow=0,
            pool_timeout=1,
        )
        reading = asyncio.Event()

        def authorize(_namespace: str, _tenant: str, action: str, _target: str) -> bool:
            if action == "subscriptions.get":
                reading.set()
            if action == "subscriptions.connection":
                return _target == connection.authorization_target("a")
            return True

        writer = Client(app, "cloud", "t", engine, authorize=authorize).subscriptions
        reader = Client(app, "cloud", "t", engine, authorize=authorize).subscriptions
        connection = sub.RabbitMQ.Connection(
            host="localhost",
            credentials=sub.SecretRef("local", version="one"),
        )
        try:
            change = await writer.upsert(
                "a",
                subscription=events,
                connection=connection,
            )
            with pytest.raises(TimeoutError):
                await reader.wait_running("a", revision=change.revision, timeout=0.1)
            assert (await writer.get("a")).revision == change.revision
            reading.clear()
            async with asyncio.timeout(3):
                pending = asyncio.create_task(
                    reader.wait_running("a", revision=change.revision, timeout=2),
                )
                await reading.wait()
                paused = await writer.pause("a")
                with pytest.raises(sub.RevisionConflict):
                    await pending
            with pytest.raises(sub.InvalidState):
                await reader.wait_running("a", revision=paused.revision, timeout=1)
            resumed = await writer.resume("a")
            reading.clear()
            async with asyncio.timeout(3):
                pending = asyncio.create_task(
                    reader.wait_running("a", revision=resumed.revision, timeout=2),
                )
                await reading.wait()
                pending.cancel()
                with pytest.raises(asyncio.CancelledError):
                    await pending
                await writer.remove("a")
            with pytest.raises(sub.NotFound):
                await reader.wait_running("a", revision=resumed.revision, timeout=1)
        finally:
            await engine.dispose()
