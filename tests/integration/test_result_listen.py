# SPDX-FileCopyrightText: Queuecumber contributors

"""Exercise PostgreSQL LISTEN/NOTIFY result waiting and fallback behavior."""

import asyncio
import json
import os
import time
from typing import TYPE_CHECKING
from uuid import uuid4

import psycopg
import pytest
from psycopg.types.json import Jsonb
from sqlalchemy import text
from sqlalchemy.ext.asyncio import create_async_engine

from queuecumber import App, Client, WorkflowContext, WorkflowFailed
from queuecumber.postgres import Postgres, _RunListener

if TYPE_CHECKING:
    from collections.abc import AsyncGenerator, Iterator

    from sqlalchemy.ext.asyncio import AsyncEngine

    from queuecumber.backend import RunKey

pytestmark = pytest.mark.skipif(
    "QUEUECUMBER_LISTEN_DSN" not in os.environ,
    reason="QUEUECUMBER_LISTEN_DSN is required for PostgreSQL LISTEN/NOTIFY tests",
)

app = App("listen-test")


@app.workflow(name="listen_test.echo.v1")
async def echo(_ctx: WorkflowContext, value: str) -> str:
    """Echo input for result notification tests."""
    return value


def _dsn() -> str:
    return os.environ["QUEUECUMBER_LISTEN_DSN"]


def _sa_dsn(dsn: str) -> str:
    if dsn.startswith("postgresql://"):
        return dsn.replace("postgresql://", "postgresql+psycopg://", 1)
    if dsn.startswith("postgres://"):
        return dsn.replace("postgres://", "postgresql+psycopg://", 1)
    return dsn


@pytest.fixture
def db() -> Iterator[psycopg.Connection]:
    """Open an autocommit control connection to the migrated journal."""
    with psycopg.connect(
        _dsn(),
        autocommit=True,
        connect_timeout=3,
        options="-c search_path=queuecumber,public",
    ) as conn:
        defn = {
            "name": echo.name,
            "kind": "workflow",
            "input": {"type": "string"},
            "output": {"type": "string"},
            "queue": "default",
            "pool": "workflow",
            "version": "1",
        }
        conn.execute(
            "insert into catalog(name, definition, registration_id) "
            "values (%s, %s, %s) on conflict (name) do nothing",
            (echo.name, Jsonb(defn), "listen-test-reg-v1"),
        )
        try:
            yield conn
        finally:
            conn.execute("delete from runs where workflow = %s", (echo.name,))
            conn.execute("delete from catalog where name = %s", (echo.name,))


@pytest.fixture
async def engine(request: pytest.FixtureRequest) -> AsyncGenerator[AsyncEngine]:
    """Create a small async SQLAlchemy engine pointing at the test journal."""
    dsn_env = getattr(request, "param", "QUEUECUMBER_LISTEN_DSN")
    dsn = os.environ.get(dsn_env, _dsn())
    # The transaction pooler in compose.yaml has MAX_PREPARED_STATEMENTS=0.
    eng = create_async_engine(
        _sa_dsn(dsn),
        pool_size=4,
        max_overflow=0,
        connect_args={"prepare_threshold": None} if dsn != _dsn() else {},
    )
    try:
        yield eng
    finally:
        await eng.dispose()


_CLOSED_STATES = frozenset({"SUCCEEDED", "FAILED", "CANCELLED", "TIMED_OUT"})


def _insert_run(
    db: psycopg.Connection,
    *,
    namespace: str,
    tenant: str,
    status: str = "RUNNING",
    result: object = None,
) -> str:
    run_id = str(uuid4())
    closed = status in _CLOSED_STATES
    db.execute(
        "insert into runs(run_id, namespace, tenant, workflow, workflow_id, "
        "input, status, result, closed_at) "
        "values (%s, %s, %s, %s, %s, %s, %s, %s, "
        "case when %s then clock_timestamp() else null end)",
        (
            run_id,
            namespace,
            tenant,
            echo.name,
            run_id,
            Jsonb("hello"),
            status,
            Jsonb(result) if result is not None else None,
            closed,
        ),
    )
    return run_id


def _count_listeners(db: psycopg.Connection) -> int:
    row = db.execute(
        "select count(*) from pg_stat_activity "
        "where datname = current_database() "
        "and query like 'LISTEN qc_run_done%'",
    ).fetchone()
    assert row is not None
    return int(row[0])


def _listener_pids(db: psycopg.Connection) -> list[int]:
    rows = db.execute(
        "select pid from pg_stat_activity "
        "where datname = current_database() "
        "and pid <> pg_backend_pid() "
        "and query like 'LISTEN qc_run_done%'",
    ).fetchall()
    return [int(r[0]) for r in rows]


async def _wait_for_listener(db: psycopg.Connection, *, min_count: int = 1) -> int:
    deadline = time.monotonic() + 3.0
    while time.monotonic() < deadline:
        count = _count_listeners(db)
        if count >= min_count:
            return count
        await asyncio.sleep(0.01)
    msg = f"Expected >= {min_count} LISTEN qc_run_done connection(s)"
    raise AssertionError(msg)


@pytest.mark.parametrize(
    "completion",
    ["already_done", "while_blocked", "before_listen"],
)
async def test_result_during_listener_startup(
    db: psycopg.Connection,
    engine: AsyncEngine,
    monkeypatch: pytest.MonkeyPatch,
    completion: str,
) -> None:
    ns, tenant = "listen-test", f"t-{uuid4().hex[:8]}"
    started = asyncio.Event()
    subscribe = asyncio.Event()
    checks: list[tuple[str, str]] = []
    if completion == "before_listen":
        # Only the wake-up on subscription can prompt a second read in time.
        monkeypatch.setattr("queuecumber.client._SLOW_POLL_SECONDS", 30)
        monkeypatch.setattr("queuecumber.client._LISTEN_FALLBACK_SECONDS", 30)

    class DelayedListener(_RunListener):
        async def _listen_once(self) -> bool:
            started.set()
            await subscribe.wait()
            return await super()._listen_once()

    class CompletingBackend(Postgres):
        async def result(self, key: RunKey) -> tuple:
            state, value = await super().result(key)
            await started.wait()
            if state == "RUNNING":
                db.execute(
                    "update runs set status='SUCCEEDED', result=%s, "
                    "closed_at=clock_timestamp() where run_id=%s",
                    (Jsonb("done"), key.run_id),
                )
                if completion == "before_listen":
                    subscribe.set()
            return state, value

    backend = CompletingBackend(engine)
    listener = DelayedListener(_dsn())
    backend._listener = listener  # noqa: SLF001
    client = Client(
        app,
        ns,
        tenant,
        backend=backend,
        authorize=lambda _ns, _tenant, action, target: (
            checks.append((action, target)) is None
        ),
    )
    try:
        ready = completion == "already_done"
        run_id = _insert_run(
            db,
            namespace=ns,
            tenant=tenant,
            status="SUCCEEDED" if ready else "RUNNING",
            result="done" if ready else None,
        )
        handle = await client.get_run(run_id)
        checks.clear()
        assert await handle.result(timeout=2) == "done"
        assert checks == [
            ("read", run_id),
            ("read_workflow", echo.name),
            ("read_result", echo.name),
        ] * (1 if ready else 2)
        assert not listener._waiters  # noqa: SLF001
    finally:
        await client.aclose()


@pytest.mark.parametrize("engine", ["QUEUECUMBER_DSN"], indirect=True)
async def test_same_run_waiters_survive_mass_cancellation(
    db: psycopg.Connection,
    engine: AsyncEngine,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    ns, tenant = "listen-test", f"t-{uuid4().hex[:8]}"
    monkeypatch.setattr("queuecumber.client._SLOW_POLL_SECONDS", 30)
    monkeypatch.setattr("queuecumber.client._LISTEN_FALLBACK_SECONDS", 30)
    all_read = asyncio.Event()
    reads = 0

    class CountingBackend(Postgres):
        async def result(self, key: RunKey) -> tuple:
            nonlocal reads
            row = await super().result(key)
            reads += 1
            if reads == 100:
                all_read.set()
            return row

    # Compose routes reads through transaction-mode PgBouncer and LISTEN directly.
    backend = CountingBackend(engine, listen_dsn=_dsn())
    client = Client(app, ns, tenant, backend=backend)
    baseline = _count_listeners(db)
    try:
        run_id = _insert_run(db, namespace=ns, tenant=tenant)
        handle = await client.get_run(run_id)
        # Start with an established subscription so each waiter reads once.
        async with backend.listen_run(run_id) as event:
            assert event is not None
            await asyncio.wait_for(event.wait(), timeout=3)
        listener = backend._listener  # noqa: SLF001
        assert listener is not None
        connection = listener._conn  # noqa: SLF001
        assert connection is not None
        assert not connection.closed
        async with asyncio.TaskGroup() as group:
            tasks = [group.create_task(handle.result(timeout=10)) for _ in range(100)]
            await asyncio.wait_for(all_read.wait(), timeout=5)
            assert _count_listeners(db) == baseline + 1
            assert len(listener._waiters[run_id]) == 100  # noqa: SLF001
            for task in tasks[:75]:
                task.cancel()
            await asyncio.gather(*tasks[:75], return_exceptions=True)
            assert all(task.cancelled() for task in tasks[:75])
            assert len(listener._waiters[run_id]) == 25  # noqa: SLF001
            db.execute(
                "update runs set status='SUCCEEDED', result=%s, "
                "closed_at=clock_timestamp() where run_id=%s",
                (Jsonb("done"), run_id),
            )
        assert [task.result() for task in tasks[75:]] == ["done"] * 25
        assert not listener._waiters  # noqa: SLF001
    finally:
        await client.aclose()
    await client.aclose()
    assert connection.closed
    assert listener._task is None  # noqa: SLF001
    assert listener._conn is None  # noqa: SLF001


async def test_twenty_five_concurrent_waiters_share_one_listener(
    db: psycopg.Connection,
    engine: AsyncEngine,
) -> None:
    ns, tenant = "listen-test", f"t-{uuid4().hex[:8]}"
    backend = Postgres(engine)
    client = Client(app, ns, tenant, backend=backend)
    baseline = _count_listeners(db)
    try:
        run_ids = [
            _insert_run(db, namespace=ns, tenant=tenant, status="RUNNING")
            for _ in range(25)
        ]
        handles = [await client.get_run(run_id) for run_id in run_ids]
        tasks = [asyncio.create_task(handle.result(timeout=5)) for handle in handles]
        await _wait_for_listener(db, min_count=baseline + 1)
        assert _count_listeners(db) == baseline + 1

        # Complete all runs and confirm notifications wake waiters rapidly.
        started = time.monotonic()
        for idx, run_id in enumerate(run_ids):
            db.execute(
                "update runs set status='SUCCEEDED', result=%s, "
                "closed_at=clock_timestamp() where run_id=%s",
                (Jsonb(f"ok-{idx}"), run_id),
            )
        results = await asyncio.gather(*tasks)
        elapsed = time.monotonic() - started
        assert results == [f"ok-{idx}" for idx in range(25)]
        # Well under the 1.0s fallback interval proves LISTEN woke the waiters.
        assert elapsed < 0.7
        assert _count_listeners(db) == baseline + 1
        assert backend._listener is not None  # noqa: SLF001
        assert not backend._listener._waiters  # noqa: SLF001
    finally:
        await client.aclose()


async def test_terminal_states_and_resource_conflict_trigger(
    db: psycopg.Connection,
    engine: AsyncEngine,
) -> None:
    ns, tenant = "listen-test", f"t-{uuid4().hex[:8]}"
    client = Client(app, ns, tenant, engine)
    try:
        # 1. Direct INSERT terminal state (RESOURCE_CONFLICT pattern).
        with psycopg.connect(
            _dsn(),
            autocommit=True,
            options="-c search_path=queuecumber,public",
        ) as sub:
            sub.execute("LISTEN qc_run_done")
            conflict_id = _insert_run(
                db,
                namespace=ns,
                tenant=tenant,
                status="FAILED",
                result="RESOURCE_CONFLICT",
            )
            payloads = [n.payload for n in sub.notifies(timeout=1.0, stop_after=1)]
            assert payloads == [conflict_id]

        conflict_handle = await client.get_run(conflict_id)
        with pytest.raises(WorkflowFailed) as exc_info:
            await conflict_handle.result(timeout=2)
        assert exc_info.value.args == ("FAILED", "RESOURCE_CONFLICT")

        # 2. Live UPDATE transitions: FAILED, CANCELLED, TIMED_OUT, NON_DETERMINISTIC.
        cases = [
            ("FAILED", "boom", False),
            ("CANCELLED", None, False),
            ("TIMED_OUT", "late", False),
            ("NON_DETERMINISTIC", None, True),
        ]
        for target_state, value, keep_open in cases:
            run_id = _insert_run(db, namespace=ns, tenant=tenant, status="RUNNING")
            handle = await client.get_run(run_id)
            task = asyncio.create_task(handle.result(timeout=2))
            await asyncio.sleep(0.05)
            started = time.monotonic()
            if keep_open:
                # NON_DETERMINISTIC keeps closed_at NULL.
                db.execute(
                    "update runs set status=%s where run_id=%s",
                    (target_state, run_id),
                )
            else:
                db.execute(
                    "update runs set status=%s, result=%s, "
                    "closed_at=clock_timestamp() where run_id=%s",
                    (
                        target_state,
                        Jsonb(value) if value is not None else None,
                        run_id,
                    ),
                )
            with pytest.raises(WorkflowFailed) as exc_info:
                await task
            elapsed = time.monotonic() - started
            assert exc_info.value.args == (target_state, value)
            assert elapsed < 0.7
    finally:
        await client.aclose()


async def test_trigger_skips_non_terminal_and_noop_updates(
    db: psycopg.Connection,
) -> None:
    ns, tenant = "listen-test", f"t-{uuid4().hex[:8]}"
    with psycopg.connect(
        _dsn(),
        autocommit=True,
        options="-c search_path=queuecumber,public",
    ) as sub:
        sub.execute("LISTEN qc_run_done")
        run_id = _insert_run(db, namespace=ns, tenant=tenant, status="QUEUED")
        db.execute("update runs set status='RUNNING' where run_id=%s", (run_id,))
        db.execute("update runs set status='WAITING' where run_id=%s", (run_id,))
        db.execute("update runs set status='NEEDS_REVIEW' where run_id=%s", (run_id,))
        assert list(sub.notifies(timeout=0.15)) == []

        db.execute(
            "update runs set status='SUCCEEDED', closed_at=clock_timestamp() "
            "where run_id=%s",
            (run_id,),
        )
        first = list(sub.notifies(timeout=1.0, stop_after=1))
        assert [n.payload for n in first] == [run_id]

        # Updating an already-closed run to the same status must not re-notify.
        db.execute("update runs set status='SUCCEEDED' where run_id=%s", (run_id,))
        assert list(sub.notifies(timeout=0.15)) == []

        # Updating non-trigger columns must not notify.
        db.execute("update runs set stopped=true where run_id=%s", (run_id,))
        assert list(sub.notifies(timeout=0.15)) == []


async def test_listener_disconnect_recovery_in_flight(
    db: psycopg.Connection,
    engine: AsyncEngine,
) -> None:
    ns, tenant = "listen-test", f"t-{uuid4().hex[:8]}"
    backend = Postgres(engine)
    client = Client(app, ns, tenant, backend=backend)
    before_pids = set(_listener_pids(db))
    try:
        run_id = _insert_run(db, namespace=ns, tenant=tenant, status="RUNNING")
        handle = await client.get_run(run_id)
        waiter = asyncio.create_task(handle.result(timeout=5))
        await _wait_for_listener(db, min_count=len(before_pids) + 1)

        our_pids = [p for p in _listener_pids(db) if p not in before_pids]
        assert len(our_pids) == 1
        old_pid = our_pids[0]

        # Kill the listener backend while the waiter is blocked.
        db.execute("select pg_terminate_backend(%s)", (old_pid,))
        await asyncio.sleep(0.25)

        # Wait for the listener to reconnect with a fresh PID.
        deadline = time.monotonic() + 3.0
        new_pid = None
        while time.monotonic() < deadline:
            current = [p for p in _listener_pids(db) if p not in before_pids]
            if current and current[0] != old_pid:
                new_pid = current[0]
                break
            await asyncio.sleep(0.02)
        assert new_pid is not None

        started = time.monotonic()
        db.execute(
            "update runs set status='SUCCEEDED', result=%s, "
            "closed_at=clock_timestamp() where run_id=%s",
            (Jsonb("recovered"), run_id),
        )
        assert await waiter == "recovered"
        assert time.monotonic() - started < 0.7
    finally:
        await client.aclose()


async def test_timeout_and_cancellation_cleanup(
    db: psycopg.Connection,
    engine: AsyncEngine,
) -> None:
    ns, tenant = "listen-test", f"t-{uuid4().hex[:8]}"
    backend = Postgres(engine)
    client = Client(app, ns, tenant, backend=backend)
    try:
        run_id = _insert_run(db, namespace=ns, tenant=tenant, status="RUNNING")
        handle = await client.get_run(run_id)

        with pytest.raises(TimeoutError):
            await handle.result(timeout=0.1)

        task = asyncio.create_task(handle.result(timeout=5))
        await asyncio.sleep(0.05)
        task.cancel()
        with pytest.raises(asyncio.CancelledError):
            await task

        assert backend._listener is not None  # noqa: SLF001
        assert not backend._listener._waiters  # noqa: SLF001
        # Verify the backend's connection still works afterward and cleans up.
        db.execute(
            "update runs set status='SUCCEEDED', result=%s, "
            "closed_at=clock_timestamp() where run_id=%s",
            (Jsonb("after-cancel"), run_id),
        )
        assert await handle.result(timeout=2) == "after-cancel"
    finally:
        await client.aclose()

    assert backend._listener is None or backend._listener._task is None  # noqa: SLF001
    assert backend._listener is None or not backend._listener._waiters  # noqa: SLF001


async def test_fallback_when_listen_disabled_or_unavailable(
    db: psycopg.Connection,
    engine: AsyncEngine,
) -> None:
    ns, tenant = "listen-test", f"t-{uuid4().hex[:8]}"
    # 1. listen=False never opens a LISTEN connection.
    disabled_backend = Postgres(engine, listen=False)
    disabled_client = Client(app, ns, tenant, backend=disabled_backend)
    try:
        run_id = _insert_run(db, namespace=ns, tenant=tenant, status="RUNNING")
        handle = await disabled_client.get_run(run_id)
        task = asyncio.create_task(handle.result(timeout=2))
        await asyncio.sleep(0.05)
        db.execute(
            "update runs set status='SUCCEEDED', result=%s, "
            "closed_at=clock_timestamp() where run_id=%s",
            (Jsonb("polled"), run_id),
        )
        assert await task == "polled"
        assert disabled_backend._listener is None  # noqa: SLF001
    finally:
        await disabled_client.aclose()

    # 2. Unreachable listen_dsn falls back transparently to polling.
    bad_backend = Postgres(
        engine,
        listen_dsn="postgresql://qc:test@127.0.0.1:1/qc",
    )
    bad_client = Client(app, ns, tenant, backend=bad_backend)
    try:
        run_id = _insert_run(db, namespace=ns, tenant=tenant, status="RUNNING")
        handle = await bad_client.get_run(run_id)
        task = asyncio.create_task(handle.result(timeout=2))
        await asyncio.sleep(0.05)
        db.execute(
            "update runs set status='SUCCEEDED', result=%s, "
            "closed_at=clock_timestamp() where run_id=%s",
            (Jsonb("fallback"), run_id),
        )
        assert await task == "fallback"
    finally:
        await bad_client.aclose()

    # 3. FeatureNotSupported marks listener permanently unsupported.
    class UnsupportedListener(_RunListener):
        async def _listen_once(self) -> bool:
            self._unsupported = True
            return False

    unsup_backend = Postgres(engine)
    unsup_backend._listener = UnsupportedListener(_dsn())  # noqa: SLF001
    unsup_client = Client(app, ns, tenant, backend=unsup_backend)
    try:
        run_id = _insert_run(db, namespace=ns, tenant=tenant, status="RUNNING")
        handle = await unsup_client.get_run(run_id)
        task = asyncio.create_task(handle.result(timeout=2))
        await asyncio.sleep(0.05)
        db.execute(
            "update runs set status='SUCCEEDED', result=%s, "
            "closed_at=clock_timestamp() where run_id=%s",
            (Jsonb("unsupported-fallback"), run_id),
        )
        assert await task == "unsupported-fallback"
    finally:
        await unsup_client.aclose()


async def test_no_engine_connection_held_while_waiting_on_listen(
    db: psycopg.Connection,
) -> None:
    """Waiters on LISTEN must not pin SQLAlchemy pool connections."""
    ns, tenant = "listen-test", f"t-{uuid4().hex[:8]}"
    # pool_size=1, max_overflow=0 would deadlock if a waiter pinned a conn.
    tiny = create_async_engine(_sa_dsn(_dsn()), pool_size=1, max_overflow=0)
    client = Client(app, ns, tenant, tiny, listen_dsn=_dsn())
    try:
        run_ids = [
            _insert_run(db, namespace=ns, tenant=tenant, status="RUNNING")
            for _ in range(5)
        ]
        handles = [await client.get_run(r) for r in run_ids]
        tasks = [asyncio.create_task(h.result(timeout=3)) for h in handles]
        await asyncio.sleep(0.1)

        # The single pooled connection must still be free for other queries.
        async with tiny.connect() as conn:
            assert (await conn.execute(text("select 1"))).scalar_one() == 1

        for r in run_ids:
            db.execute(
                "update runs set status='SUCCEEDED', result=%s, "
                "closed_at=clock_timestamp() where run_id=%s",
                (Jsonb(json.dumps("ok").strip('"')), r),
            )
        assert await asyncio.gather(*tasks) == ["ok"] * 5
    finally:
        await client.aclose()
        await tiny.dispose()
