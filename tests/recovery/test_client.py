# SPDX-FileCopyrightText: Queuecumber contributors

"""The SDK can use a backend without opening any PostgreSQL connections."""

import asyncio
from contextlib import asynccontextmanager
from typing import TYPE_CHECKING, get_args
from unittest.mock import AsyncMock, Mock, call

import psycopg
import pytest

from queuecumber import App, Client, WorkflowContext
from queuecumber.backend import Backend, ClientCommand, RunKey
from queuecumber.postgres import (
    Postgres,
    _derive_listen_dsn,
    _normalize_dsn,
    _RunListener,
)

if TYPE_CHECKING:
    from collections.abc import AsyncGenerator, Awaitable, Callable

app = App("cloud")


@app.workflow(name="backend.label.v1")
async def label(_ctx: WorkflowContext, order: str) -> str:
    """Produce a label for the client test."""
    return order


class RecordingBackend:
    """Record client operations without contacting PostgreSQL."""

    def __init__(self) -> None:
        """Start with empty command and read histories."""
        self.commands = []
        self.reads = []

    async def execute(
        self,
        operation: str,
        request: dict,
        *,
        session: object | None = None,
    ) -> object:
        """Record a backend command and its transaction."""
        self.commands.append((operation, request, session))
        if operation == "start_many":
            return [item["key"] for item in request["items"]]
        return {"start": "one", "rerun": "two", "signal": 1}.get(operation, True)

    async def workflow(self, key: RunKey) -> str:
        """Return the workflow registered for the run."""
        self.reads.append(key)
        return label.name

    async def result(self, key: RunKey) -> tuple:
        """Read the stored result for a run."""
        self.reads.append(key)
        return "SUCCEEDED", "BOX-17"

    async def child_summary(self, key: RunKey) -> dict:
        """Return child counts grouped by state."""
        self.reads.append(key)
        return {"FAILED": 1}

    async def failed_children(self, key: RunKey) -> list[str]:
        """List children eligible for rerun."""
        self.reads.append(key)
        return ["failed"]


def test_backend_choice() -> None:
    engine = Mock()
    assert Client(app, "cloud", "shop", engine).engine is engine
    backend: Backend = Postgres(engine)
    explicit = Client(app, "cloud", "shop", backend=backend)
    assert explicit.engine is engine
    with pytest.raises(TypeError):
        Client(app, "cloud", "shop")
    with pytest.raises(TypeError):
        Client(app, "cloud", "shop", object(), backend=RecordingBackend())


async def test_backend_dispatch_and_scope() -> None:
    backend = RecordingBackend()
    client = Client(app, "cloud", "shop", backend=backend)
    handle = await client.start(label, "BOX-17", idempotency_key="order")
    handles = await client.start_many(
        label,
        ["BOX-1", "BOX-2"],
        idempotency_keys=["b", "a"],
    )
    assert [h.run_id for h in handles] == ["b", "a"]
    assert await handle.status() == "SUCCEEDED"
    assert await handle.result() == "BOX-17"
    assert await client.summary(handle.run_id) == {"FAILED": 1}
    await client.signal("one", "ok", signal_id="event")
    await client.cancel("one")
    await client.resume("one", step="s1", revision=2, decision="d")
    await client.schedule("daily", label, "BOX-17", interval=60)
    await client.pause_schedule("daily")
    other = await client.rerun(
        "one",
        idempotency_key="retry",
        failed_only=True,
    )
    assert other.run_id == "two"
    assert backend.reads[-1] == RunKey("cloud", "shop", "two")
    assert set(backend.reads[:-1]) == {RunKey("cloud", "shop", "one")}
    assert [op for op, _, _ in backend.commands] == [
        "start",
        "start_many",
        "signal",
        "cancel",
        "resume",
        "schedule",
        "pause_schedule",
        "rerun",
    ]
    assert {op for op, _, _ in backend.commands} == set(
        get_args(ClientCommand.__value__),
    )
    for _, request, session in backend.commands:
        assert (request["namespace"], request["tenant"]) == ("cloud", "shop")
        assert session is None


async def test_denied_child_blocks_rerun() -> None:
    backend = RecordingBackend()
    client = Client(
        app,
        "cloud",
        "shop",
        backend=backend,
        authorize=lambda _ns, _tenant, _action, target: target != "failed",
    )
    with pytest.raises(PermissionError):
        await client.rerun(
            "one",
            idempotency_key="retry",
            failed_only=True,
        )
    assert not backend.commands


async def test_adaptive_polling_and_authorization() -> None:
    states = iter([("RUNNING", None), ("RUNNING", None), ("SUCCEEDED", "BOX-18")])
    checks: list[tuple[str, str]] = []
    poller_entries = 0

    class FastBackend(RecordingBackend):
        @asynccontextmanager
        async def result_poller(
            self,
        ) -> AsyncGenerator[Callable[[RunKey], Awaitable[tuple[str, object]]]]:
            nonlocal poller_entries
            poller_entries += 1

            async def read(key: RunKey) -> tuple[str, object]:
                self.reads.append(key)
                return next(states)

            yield read

    backend = FastBackend()
    client = Client(
        app,
        "cloud",
        "shop",
        backend=backend,
        authorize=lambda _ns, _tenant, action, target: (
            checks.append((action, target)) is None
        ),
    )
    handle = await client.start(label, "BOX-18", idempotency_key="fast")
    assert await handle.result(timeout=1) == "BOX-18"
    assert poller_entries == 1
    assert len(backend.reads) == 3
    expected_read = [
        ("read", handle.run_id),
        ("read_workflow", label.name),
        ("read_result", label.name),
    ]
    assert checks == [("start", label.name)] + expected_read * 3

    plain_states = iter([("RUNNING", None), ("SUCCEEDED", "BOX-19")])

    class PlainBackend(RecordingBackend):
        async def result(self, key: RunKey) -> tuple:
            self.reads.append(key)
            return next(plain_states)

    plain_client = Client(app, "cloud", "shop", backend=PlainBackend())
    plain_handle = await plain_client.start(label, "BOX-19", idempotency_key="plain")
    assert await plain_handle.result(timeout=1) == "BOX-19"


def test_listen_options_and_dsn_helpers() -> None:
    engine = Mock()
    engine.url = None
    assert _derive_listen_dsn(engine) is None
    assert (
        _normalize_dsn("postgresql+psycopg://u:p@h:5432/db")
        == "postgresql://u:p@h:5432/db"
    )
    assert (
        _normalize_dsn("postgres+psycopg://u:p@h:5432/db")
        == "postgresql://u:p@h:5432/db"
    )
    assert _normalize_dsn("host=localhost dbname=qc") == "host=localhost dbname=qc"
    with pytest.raises(TypeError, match="listen options"):
        Client(app, "cloud", "shop", backend=RecordingBackend(), listen=False)
    with pytest.raises(TypeError, match="listen options"):
        Client(
            app,
            "cloud",
            "shop",
            backend=RecordingBackend(),
            listen_dsn="postgresql://u:p@h/db",
        )


@pytest.mark.parametrize("failure", ["error", "timeout", "cancel"])
async def test_listen_setup_closes_partial_connection(
    monkeypatch: pytest.MonkeyPatch,
    failure: str,
) -> None:
    entered = asyncio.Event()

    async def execute(query: str) -> None:
        assert query == "LISTEN qc_run_done"
        entered.set()
        if failure == "error":
            raise psycopg.OperationalError
        await asyncio.Event().wait()

    conn = AsyncMock(spec=psycopg.AsyncConnection)
    conn.execute.side_effect = execute
    connect = AsyncMock(return_value=conn)
    monkeypatch.setattr(psycopg.AsyncConnection, "connect", connect)
    if failure == "timeout":
        monkeypatch.setattr("queuecumber.postgres._CONNECT_TIMEOUT_SECONDS", 0)
    listener = _RunListener("dbname=qc")
    task = asyncio.create_task(listener._listen_once())  # noqa: SLF001
    async with asyncio.timeout(1):
        await entered.wait()
        if failure == "cancel":
            task.cancel()
            with pytest.raises(asyncio.CancelledError):
                await task
        else:
            await task
    conn.close.assert_awaited_once_with()


async def test_listen_reconnect_backoff_resets_after_subscription(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    first, second = (AsyncMock(spec=psycopg.AsyncConnection) for _ in range(2))
    for conn in (first, second):
        conn.notifies.side_effect = psycopg.OperationalError
    connect = AsyncMock(
        side_effect=[
            first,
            psycopg.OperationalError,
            second,
            psycopg.NotSupportedError,
        ],
    )
    monkeypatch.setattr(psycopg.AsyncConnection, "connect", connect)
    sleep = AsyncMock()
    monkeypatch.setattr(asyncio, "sleep", sleep)
    listener = _RunListener("dbname=qc")
    await listener._run()  # noqa: SLF001
    assert sleep.await_args_list == [call(0.05), call(0.1), call(0.05)]


async def test_listen_backend_subscribe_before_read_and_fallback() -> None:
    events: list[str] = []
    states = iter([("RUNNING", None), ("SUCCEEDED", "BOX-20")])
    active = True
    checks: list[tuple[str, str]] = []
    poller_entries = 0

    class ListenBackend(RecordingBackend):
        @asynccontextmanager
        async def listen_run(
            self,
            run_id: str,
        ) -> AsyncGenerator[asyncio.Event | None]:
            events.append(f"sub:{run_id}")
            try:
                if not active:
                    yield None
                    return
                ev = asyncio.Event()
                # Wake shortly after subscribe so result() re-checks once.
                asyncio.get_running_loop().call_later(0.01, ev.set)
                yield ev
            finally:
                events.append(f"unsub:{run_id}")

        @asynccontextmanager
        async def result_poller(
            self,
        ) -> AsyncGenerator[Callable[[RunKey], Awaitable[tuple[str, object]]]]:
            nonlocal poller_entries
            poller_entries += 1

            async def read(key: RunKey) -> tuple[str, object]:
                self.reads.append(key)
                return next(states)

            yield read

        async def result(self, key: RunKey) -> tuple:
            events.append(f"read:{key.run_id}")
            self.reads.append(key)
            return next(states)

    backend = ListenBackend()
    client = Client(
        app,
        "cloud",
        "shop",
        backend=backend,
        authorize=lambda _ns, _tenant, action, target: (
            checks.append((action, target)) is None
        ),
    )
    handle = await client.start(label, "BOX-20", idempotency_key="listen")
    modes: set[str] = set()
    handle._wait_modes = modes  # noqa: SLF001
    assert await handle.result(timeout=1) == "BOX-20"
    assert modes == {"LISTEN"}
    assert events == ["sub:one", "read:one", "read:one", "unsub:one"]
    assert poller_entries == 0
    expected_read = [
        ("read", "one"),
        ("read_workflow", label.name),
        ("read_result", label.name),
    ]
    assert checks == [("start", label.name)] + expected_read * 2

    # Fallback to adaptive fast polling when listen_run yields None.
    active = False
    states = iter([("RUNNING", None), ("SUCCEEDED", "BOX-21")])
    checks.clear()
    events.clear()
    modes.clear()
    assert await handle.result(timeout=1) == "BOX-21"
    assert modes == {"polling"}
    assert poller_entries == 1
    assert events == ["sub:one", "unsub:one"]
    assert checks == expected_read * 2


async def test_poll_rechecks_result_permission_before_next_read() -> None:
    allowed = True

    class RevokingBackend(RecordingBackend):
        async def result(self, key: RunKey) -> tuple:
            nonlocal allowed
            self.reads.append(key)
            allowed = False
            return "RUNNING", None

    backend = RevokingBackend()
    client = Client(
        app,
        "cloud",
        "shop",
        backend=backend,
        authorize=lambda _n, _t, action, _target: allowed or action != "read_result",
    )
    handle = await client.start(label, "BOX")
    with pytest.raises(PermissionError, match="read_result"):
        await handle.result(timeout=1)
    assert len(backend.reads) == 1


async def test_wait_modes_during_disconnect() -> None:
    event = asyncio.Event()
    states = iter(["RUNNING", "RUNNING", "SUCCEEDED", "SUCCEEDED"])

    class BackendWithDisconnect(RecordingBackend):
        _listen_connected = True

        @asynccontextmanager
        async def listen_run(self, _run_id: str) -> AsyncGenerator[asyncio.Event]:
            yield event

        async def result(self, key: RunKey) -> tuple:
            self.reads.append(key)
            self._listen_connected = len(self.reads) == 1
            if self._listen_connected:
                event.set()
            return next(states), "BOX-22"

    client = Client(app, "cloud", "shop", backend=BackendWithDisconnect())
    handle = await client.start(label, "BOX-22", idempotency_key="gap")
    modes: set[str] = set()
    handle._wait_modes = modes  # noqa: SLF001
    assert await handle.result(timeout=1) == "BOX-22"
    assert modes == {"LISTEN", "polling"}
    modes.clear()
    assert await handle.result(timeout=1) == "BOX-22"
    assert not modes


@pytest.mark.parametrize(
    ("connected", "expected"),
    [(True, "polling"), (False, "LISTEN")],
)
async def test_wait_mode_uses_actual_wakeup(
    monkeypatch: pytest.MonkeyPatch,
    expected: str,
    *,
    connected: bool,
) -> None:
    monkeypatch.setattr("queuecumber.client._LISTEN_FALLBACK_SECONDS", 0.01)
    event = asyncio.Event()

    class Listener(RecordingBackend):
        _listen_connected = connected

        @asynccontextmanager
        async def listen_run(self, _run_id: str) -> AsyncGenerator[asyncio.Event]:
            yield event

        async def result(self, key: RunKey) -> tuple:
            self.reads.append(key)
            if len(self.reads) == 1:
                if not connected:
                    asyncio.get_running_loop().call_soon(event.set)
                return "RUNNING", None
            return "SUCCEEDED", "BOX-23"

    client = Client(app, "cloud", "shop", backend=Listener())
    handle = await client.start(label, "BOX-23", idempotency_key="actual")
    modes: set[str] = set()
    handle._wait_modes = modes  # noqa: SLF001
    assert await handle.result(timeout=1) == "BOX-23"
    assert modes == {expected}


async def test_batch_is_validated_before_dispatch() -> None:
    backend = RecordingBackend()
    client = Client(app, "cloud", "shop", backend=backend)
    with pytest.raises(TypeError, match="sequence"):
        await client.start_many(label, "BOX")
    with pytest.raises(TypeError, match="sequence"):
        await client.start_many(label, ["box"], idempotency_keys="x")
    assert await client.start_many(label, []) == []
    with pytest.raises(ValueError, match="idempotency key"):
        await client.start_many(label, ["box"], idempotency_keys=[])
    denied = Client(app, "cloud", "shop", backend=backend, authorize=lambda *_: False)
    with pytest.raises(PermissionError):
        await denied.start_many(label, ["box"])
    assert backend.commands == []


async def test_business_addresses() -> None:
    backend = RecordingBackend()
    client = Client(app, "cloud", "shop", backend=backend)
    await client.start_many(label, ["A", "B"], workflow_ids=["box/A", None])
    items = backend.commands[0][1]["items"]
    assert [item["workflow_id"] for item in items] == ["box/A", None]
    for ids in (["single"], ["ok", ""], "ab"):
        with pytest.raises((ValueError, TypeError)):
            await client.start_many(label, ["A", "B"], workflow_ids=ids)
    with pytest.raises(NotImplementedError):
        await client.get_active_run(workflow_id="box/A")
    with pytest.raises(NotImplementedError):
        await client.signal_by_workflow_id(workflow_id="box/A", signal_id="x", value=1)
    assert len(backend.commands) == 1
