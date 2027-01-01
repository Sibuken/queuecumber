# SPDX-FileCopyrightText: Queuecumber contributors

"""AC10, AC13 and AC26. Application-owned credentials and worker selection."""

from dataclasses import replace
from pathlib import Path

import pytest
from sqlalchemy.ext.asyncio import create_async_engine

from queuecumber import App, Client
from queuecumber.subscriptions import (
    Credentials,
    DefinitionConflict,
    InvalidConfiguration,
    RabbitMQ,
    SecretRef,
    SecretRequest,
)
from tests.subscriptions.lab import (
    brokers,
    channel,
    command,
    connect,
    database,
    manifest,
    process,
    wait_for,
    worker_env,
)
from tests.subscriptions.test_brokers import (
    binding,
    change,
    count,
    event,
    publish,
    status,
)
from tests.subscriptions.test_registry import SCOPE, add, register, start, worker


def test_ac10_provider_identity() -> None:
    app = App("cloud")

    @app.secret_provider("application")
    async def resolve(ref: SecretRequest) -> Credentials:
        return Credentials(ref.id, "private-value")

    assert "private-value" not in repr(Credentials("reader", "private-value"))
    with pytest.raises(DefinitionConflict):
        app.secret_provider("application")(resolve)
    auth = SecretRef("reader", provider="application", version="one")
    connection = RabbitMQ.Connection(host="east", credentials=auth)
    assert connection.authorization_target("A") != replace(
        connection,
        credentials=replace(auth, provider=None),
    ).authorization_target("A")
    for name in ("", "module:app", "../oops"):
        with pytest.raises(InvalidConfiguration):
            replace(
                connection,
                credentials=replace(auth, provider=name),
            ).authorization_target("A")


def test_ac13_provider_scope() -> None:
    with database() as env, connect(env) as db:
        plan = manifest(env)["subscriptions"][0]
        cfg = {
            "endpoint": SCOPE["endpoint"],
            "metadata": {},
            "credential": {
                "kind": "ref",
                "id": "test",
                "version": "one",
                "provider": "application",
            },
        }
        assert add(db, plan, "site", config=cfg)["changed"]
        for scope in (
            SCOPE,
            SCOPE | {"provider": "wrong"},
            SCOPE | {"provider": "application", "versions": ["two"]},
        ):
            assert worker(db, "claim", register(db, plan, scopes=[scope])) == []
        right = register(db, plan, scopes=[SCOPE | {"provider": "application"}])
        assert worker(db, "claim", right)[0]["token"]["id"] == "site"
        cfg["credential"]["provider"] = "module:app"
        assert add(db, plan, "bad", config=cfg)["error"] == "InvalidConfiguration"


async def test_ac10_ac26_provider_lifecycle(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.syspath_prepend(str(Path(__file__).with_name("fixtures")))
    from resources import app, events

    from tests.subscriptions.fixtures.provider_app import rsa_fixture

    with (
        database() as env,
        connect(env) as db,
        brokers(env, tmp_path) as nodes,
        database(migrate=False) as service,
        connect(service) as accounts,
    ):
        key = tmp_path / "app.pem"
        command(
            "openssl",
            "genpkey",
            "-algorithm",
            "RSA",
            "-pkeyopt",
            "rsa_keygen_bits:2048",
            "-out",
            key,
        )
        ciphertext = rsa_fixture(key, "-encrypt", env["QC_LAB_PASSWORD"].encode())
        ch = channel(env, nodes["east"][0])
        entry = binding("east", nodes["east"][0], tmp_path) | {
            "provider": "application",
            "versions": ["one", "two", "broken"],
        }
        runtime = worker_env(env, tmp_path, [entry]) | {
            "QUEUECUMBER_APP": "provider_app:app",
            "APPLICATION_DSN": service["QUEUECUMBER_DSN"],
            "ACCOUNT_KEY": str(key),
        }
        accounts.execute(
            "create table public.accounts (tenant text, secret text, version text,"
            " username text, ciphertext bytea)",
        )

        def provision(version: str) -> None:
            accounts.execute(
                "insert into public.accounts values('test','lab',%s,'lab',%s)",
                (version, ciphertext),
            )

        accounts.execute("create table public.lookups (version text)")
        provision("one")
        log = tmp_path / "reader.log"
        engine = create_async_engine(
            env["QUEUECUMBER_DSN"].replace("postgresql:", "postgresql+psycopg:"),
        )
        client = Client(app, "cloud", "test", engine, authorize=lambda *_: True)

        async def rotate(version: str) -> int:
            connection = RabbitMQ.Connection(
                **entry["endpoint"],
                credentials=SecretRef("lab", provider="application", version=version),
            )
            result = await client.subscriptions.upsert(
                "east",
                subscription=events,
                connection=connection,
            )
            return result.revision

        await rotate("one")
        with process(
            runtime | {"QUEUECUMBER_APP": "resources:app"},
            tmp_path / "absent.log",
        ) as missing:
            assert missing.wait(timeout=8) != 0
            assert count(db, "subscription_capabilities") == 0
        with process(runtime, log):
            wait_for(lambda: status(db, "east")["state"] == "RUNNING")
            start(db, "resource/east/r-7")
            publish(ch, event("first"))
            publish(ch, event("second"))
            wait_for(lambda: count(db) == 2)
            assert accounts.execute(
                "select version from public.lookups",
            ).fetchall() == [
                ("one",),
            ]
            change(db, "east", "restart")
            wait_for(
                lambda: (
                    accounts.execute("select count(*) from public.lookups").fetchone()
                    == (2,)
                ),
            )
            revision = await rotate("two")
            wait_for(lambda: status(db, "east")["state"] == "RECONNECTING")
            provision("two")
            wait_for(lambda: status(db, "east")["applied_revision"] == revision)
            assert count(db, "subscription_secrets") == 0
            assert env["QC_LAB_PASSWORD"] not in str(
                db.execute("select config from subscriptions").fetchall(),
            )
            await rotate("broken")
            wait_for(lambda: status(db, "east")["state"] == "FAILED")
            assert status(db, "east")["error_kind"] == "credentials"
        assert "private-value" not in log.read_text()
        assert env["QC_LAB_PASSWORD"] not in log.read_text()
        await client.aclose()
        await engine.dispose()
        ch.connection.close()
