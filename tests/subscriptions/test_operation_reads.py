# SPDX-FileCopyrightText: Queuecumber contributors

"""QC-01. Public SDK recovery against a disposable PostgreSQL 15 journal."""

from pathlib import Path
from uuid import uuid4

import pytest
from sqlalchemy import text
from sqlalchemy.ext.asyncio import AsyncSession, create_async_engine

from queuecumber import App, Client, OperationReadError, RunHandle
from queuecumber.outbox import OutboxStart
from tests.subscriptions.lab import BIN, command, connect, database, process, wait_for


@pytest.fixture
async def journal(monkeypatch):
    monkeypatch.syspath_prepend(str(Path(__file__).with_name("fixtures")))
    import operations as ops

    with database(migrate=False) as env, connect(env) as db:
        env["QUEUECUMBER_APP"] = "operations:app"
        command(BIN, "db", "migrate", env=env)
        engine = create_async_engine(
            env["QUEUECUMBER_DSN"].replace("postgresql:", "postgresql+psycopg:"),
        )
        client = Client(ops.app, "cloud", "team", engine)
        try:
            yield client, ops, db, env
        finally:
            await client.aclose()
            await engine.dispose()


async def test_qc01_transaction_and_complete_search(journal):
    c, ops, _, _ = journal
    key = "private-key"
    names = {"vm.v1", "vm.v2"}
    item = ops.Command("one", "batch")
    find = c.find_runs_by_key
    for empty in (set(), [""], "vm.v1"):
        with pytest.raises(ValueError, match="workflow"):
            await find(key, workflows=empty)
    async with AsyncSession(c.engine) as session:
        for commit in (False, True):
            first = await c.start(
                ops.first,
                item,
                idempotency_key=key,
                workflow_id="vm/1",
                session=session,
            )
            batch = await c.start_many(
                ops.second,
                [item],
                idempotency_keys=[key],
                workflow_ids=["vm/1"],
                session=session,
            )
            await c.start(ops.reserve, item, idempotency_key=key, session=session)
            links = await find(key, workflows=names, session=session)
            assert [x.run_id for x in links] == [first.run_id, batch[0].run_id]
            assert [x.workflow for x in links] == sorted(names)
            assert await find(key, workflows=names) == ()
            assert await c.get_run_details(first.run_id) is None
            assert await c.get_run_keys(first.run_id, session=session) == links[:1]
            assert (
                await c.get_run_details(first.run_id, session=session)
            ).input.value == item
            assert len((await c.list_workflow_runs("vm/1", session=session)).runs) == 2
            c.authorize = lambda _n, _t, _a, target: target != "vm.v2"
            with pytest.raises(PermissionError) as error:
                await find(key, workflows=names, session=session)
            assert key not in str(error.value)
            assert session.in_transaction()
            assert await session.scalar(text("select 1")) == 1
            c.authorize = None
            if commit:
                await session.commit()
            else:
                await session.rollback()
                assert await find(key, workflows=names, session=session) == ()
                assert await c.get_run_details(first.run_id) is None
    async with AsyncSession(c.engine) as other:
        assert await find(key, workflows=names, session=other) == links
        assert await find(key, workflows={"vm.v1"}) == links[:1]
        assert await find("missing", workflows=names) == ()


async def test_qc01_database_denial_preserves_session(journal):
    c, ops, db, _ = journal
    db.execute("create role qc_limited")
    db.execute("grant usage on schema queuecumber to qc_limited")
    async with AsyncSession(c.engine) as session, session.begin():
        run = await c.start(
            ops.first,
            ops.Command("node", "batch"),
            idempotency_key="private-key",
            session=session,
        )
        tx = await session.scalar(text("select txid_current()"))
        await session.execute(text("set local role qc_limited"))
        # A session-level nested transaction would flush unrelated ORM changes.
        pending = OutboxStart()
        session.add(pending)
        with pytest.raises(PermissionError) as error:
            await c.find_runs_by_key(
                "private-key",
                workflows={"vm.v1"},
                session=session,
            )
        assert "private-key" not in str(error.value)
        assert error.value.__context__ is None
        # Inspect the transaction without triggering the ORM's own autoflush.
        conn = await session.connection()
        assert await conn.scalar(text("select txid_current()")) == tx
        await conn.execute(text("reset role"))
        (link,) = await c.get_run_keys(run.run_id, session=session)
        assert link.key == "private-key"
        assert pending in session.new
        session.expunge(pending)
        assert await c.get_run_details(run.run_id) is None
    assert (await c.get_run_details(run.run_id)).status == "QUEUED"


def finish_runs(env, db, tmp_path, count):
    with process(
        env
        | {"QUEUECUMBER_POOLS": '{"workflow":1}', "QUEUECUMBER_HTTP": "127.0.0.1:0"},
        tmp_path / "executor.log",
        only=False,
    ):
        query = "select count(*) from runs where closed_at is not null"
        wait_for(lambda: db.execute(query).fetchone()[0] == count)


async def test_qc01_handle_permissions(journal, tmp_path):
    c, ops, db, env = journal
    item = ops.Command("node", "batch")
    run = await c.start(ops.first, item, workflow_id="vm")
    batch = await c.start_many(ops.first, [item])
    handles = [
        run,
        *batch,
        await c.get_run(run.run_id),
        await c.get_active_run(workflow_id="vm"),
        RunHandle(c, run.run_id, ops.Command),
    ]
    c.authorize = lambda _ns, _t, action, _name: action != "read_workflow"
    with pytest.raises(PermissionError, match="read_workflow"):
        await c.get_active_run(workflow_id="vm")
    finish_runs(env, db, tmp_path, 2)
    for action in ("read_result", "read_workflow"):
        c.authorize = lambda _ns, _t, a, name, blocked=action: (
            (a, name) != (blocked, "vm.v1")
        )
        with pytest.raises(PermissionError, match=action):
            await c.get_run_details(run.run_id)
        for handle in handles:
            with pytest.raises(PermissionError, match=action):
                await handle.result(timeout=2)
        if action == "read_result":
            assert await run.status() == "SUCCEEDED"
        else:
            with pytest.raises(PermissionError, match=action):
                await run.status()
            with pytest.raises(PermissionError, match=action):
                await c.get_run(run.run_id)
    c.authorize = None
    assert await run.result(timeout=2) == item


async def test_qc01_values_and_retention(journal, tmp_path):
    c, ops, db, env = journal
    item = ops.Command("node", "batch")
    run = await c.start(ops.second, item, idempotency_key="a", request_ttl=60)
    alias = await c.start(ops.second, item, idempotency_key="b")
    assert run.run_id == alias.run_id
    db.execute(
        "update request_keys set expires_at=now()-interval '1 second' where key='a'",
    )
    a, b = await c.get_run_keys(run.run_id)
    assert a.expired
    assert a.expires_at
    assert not b.expired
    assert b.expires_at is None
    for link in (a, b):
        assert await c.find_runs_by_key(link.key, workflows={"vm.v2"}) == (link,)
    db.execute("delete from request_keys where key='a'")
    assert await c.get_run_keys(run.run_id) == (b,)
    before = await c.get_run_details(run.run_id)
    assert before.status == "QUEUED"
    assert before.input.value == item
    assert before.result.state == "pending"
    null = await c.start(ops.reserve, item, idempotency_key="reserve")
    denied = await c.start(ops.compensate, item, idempotency_key="command")
    (decision,) = await c.find_runs_by_key("command", workflows={"vm.v1", "refused"})
    assert decision.workflow == "refused"
    assert decision.run_id == denied.run_id
    assert (await c.get_run_details(decision.run_id)).input.value == item
    finish_runs(env, db, tmp_path, 3)
    assert (await c.get_run_details(run.run_id)).result.value == item
    result = (await c.get_run_details(null.run_id)).result
    assert result.state == "available"
    assert result.value is None
    assert (await c.get_run_details(denied.run_id)).result.state == "failed"
    old = Client(App("cloud"), "cloud", "team", c.engine)
    details = await old.get_run_details(run.run_id)
    assert details.status == "SUCCEEDED"
    assert details.workflow == "vm.v2"
    assert details.input.state == details.result.state == "missing_schema"
    assert await old.get_run_keys(run.run_id) == (b,)
    db.execute("update runs set result='123' where run_id=%s", (run.run_id,))
    assert (await c.get_run_details(run.run_id)).result.state == "decode_error"
    db.execute("update runs set result=null where run_id=%s", (run.run_id,))
    assert (await c.get_run_details(run.run_id)).result.state == "unavailable"
    db.execute("update request_keys set run_id=gen_random_uuid() where key='b'")
    (orphan,) = await c.find_runs_by_key("b", workflows={"vm.v2"})
    assert not orphan.run_available
    assert await c.get_run_details(orphan.run_id) is None


async def test_qc01_history_and_batch(journal):
    c, ops, db, _ = journal
    large = "".join(str(uuid4()) for _ in range(200))
    long_run = await c.start(ops.first, ops.Command("vm", "one"), workflow_id=large)
    assert (await c.list_workflow_runs(large)).runs[0].run_id == long_run.run_id
    assert (await c.list_workflow_runs(large + "x")).runs == ()
    keys = [f"batch/{n}" for n in range(5)]
    items = [ops.Command(str(n), "batch") for n in range(5)]
    batch = await c.start_many(
        ops.first,
        items,
        idempotency_keys=keys,
        workflow_ids=["vm"] * 5,
    )
    db.execute("update runs set submitted_at=statement_timestamp()")
    db.execute(
        "update runs set status='FAILED', closed_at=now() where run_id=%s",
        (batch[0].run_id,),
    )
    page = await c.list_workflow_runs("vm", limit=2)
    cursor = page.next_cursor
    await c.start(ops.first, items[0], workflow_id="vm")
    history = list(page.runs)
    while page.next_cursor:
        page = await c.list_workflow_runs("vm", limit=2, cursor=page.next_cursor)
        history.extend(page.runs)
    assert [r.run_id for r in history] == sorted(
        (h.run_id for h in batch),
        reverse=True,
    )
    assert {r.status for r in history} == {"FAILED", "QUEUED"}
    assert (await c.get_run_keys(batch[0].run_id))[0].key == keys[0]
    matches = [await c.find_runs_by_key(k, workflows={"vm.v1", "vm.v2"}) for k in keys]
    assert [link.run_id for (link,) in matches] == [h.run_id for h in batch]
    await c.start(ops.second, items[0], idempotency_key=keys[0])
    assert len(await c.find_runs_by_key(keys[0], workflows={"vm.v1", "vm.v2"})) == 2
    for ns, team in (("elsewhere", "team"), ("cloud", "elsewhere")):
        other = Client(ops.app, ns, team, c.engine)
        their = await other.start(
            ops.first,
            items[0],
            idempotency_key=keys[0],
            workflow_id="vm",
        )
        assert (await other.find_runs_by_key(keys[0], workflows={"vm.v1"}))[
            0
        ].run_id == their.run_id
        assert await other.get_run_keys(batch[0].run_id) == ()
        assert await other.get_run_details(batch[0].run_id) is None
        with pytest.raises(ValueError, match="cursor"):
            await other.list_workflow_runs("vm", cursor=cursor)
    for action, call in (
        ("read_workflow", c.get_run_details),
        ("read_keys", c.get_run_keys),
        ("read_input", c.get_run_details),
        ("read_result", c.get_run_details),
        ("read", c.get_run_details),
        ("history", c.list_workflow_runs),
    ):
        c.authorize = lambda _n, _t, a, _target, blocked=action: a != blocked
        with pytest.raises(PermissionError):
            await call("vm" if action == "history" else batch[0].run_id)
    c.authorize = None
    async with AsyncSession(c.engine) as interrupted:
        pid = await interrupted.scalar(text("select pg_backend_pid()"))
        db.execute("select pg_terminate_backend(%s)", (pid,))
        with pytest.raises(OperationReadError) as error:
            await c.find_runs_by_key(
                "private-key",
                workflows={"vm.v1"},
                session=interrupted,
            )
        assert "private-key" not in str(error.value)
        assert error.value.__context__ is None


async def test_qc01_repeatable_read_and_recovery(journal):
    c, ops, _, _ = journal
    commands = {"vm.v1", "vm.v2"}
    items = [ops.Command(f"node-{i}", "batch") for i in range(3)]
    keys = [f"request-{i}" for i in range(3)]
    runs = await c.start_many(
        ops.first,
        items,
        idempotency_keys=keys,
        workflow_ids=[i.node for i in items],
    )
    quota = await c.start(ops.reserve, items[0], idempotency_key="request")
    await c.start(ops.first, items[0], workflow_id=items[0].node)
    async with AsyncSession(c.engine) as session:
        await session.execute(text("set transaction isolation level repeatable read"))
        (first,) = await c.get_run_keys(runs[0].run_id, session=session)
        batch = first.key.removesuffix("-0")
        (reservation,) = await c.find_runs_by_key(
            batch,
            workflows={"quota"},
            session=session,
        )
        assert reservation.run_id == quota.run_id
        await c.start(ops.second, items[1], idempotency_key=keys[1])

        async def recover():
            recovered = []
            for index in range(len(items)):
                matches = await c.find_runs_by_key(
                    f"{batch}-{index}",
                    workflows=commands,
                    session=session,
                )
                if (
                    len(matches) != 1
                    or matches[0].expired
                    or not matches[0].run_available
                ):
                    return None
                recovered.append(matches[0].run_id)
            return recovered

        assert await recover() == [run.run_id for run in runs]
        await session.rollback()
        assert await recover() is None
        for size in (0, 101):
            with pytest.raises(ValueError, match="page size"):
                await c.list_workflow_runs(items[0].node, limit=size)
