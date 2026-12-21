# SPDX-FileCopyrightText: Queuecumber contributors

"""PostgreSQL implementation of the workflow client contract."""

import asyncio
import logging
from contextlib import asynccontextmanager, suppress
from typing import TYPE_CHECKING, Any

import psycopg
from sqlalchemy import URL, text
from sqlalchemy.ext.asyncio import AsyncEngine, AsyncSession

from queuecumber.codec import encode

if TYPE_CHECKING:
    from collections.abc import AsyncGenerator, Awaitable, Callable

    from queuecumber.backend import RunKey

_LOG = logging.getLogger(__name__)
_RUN_DONE_CHANNEL = "qc_run_done"
_CONNECT_TIMEOUT_SECONDS = 5.0
_INITIAL_BACKOFF_SECONDS = 0.05
_MAX_BACKOFF_SECONDS = 2.0
_RECONNECT_COOLDOWN_SECONDS = 5.0

_APPLY = text("select queuecumber.apply(:op, cast(:request as jsonb))")
_WORKFLOW = text("""
    select workflow from queuecumber.runs
    where run_id=:run and namespace=:ns and tenant=:tenant
""")
_RESULT = text("""
    select status, result from queuecumber.runs
    where run_id=:run and namespace=:ns and tenant=:tenant
""")
_CHILD_SUMMARY = text("""
    select y.status, count(*) from queuecumber.children c
    join queuecumber.runs y on y.run_id=c.child
    where c.parent=:run and y.namespace=:ns and y.tenant=:tenant
    group by y.status
""")
_FAILED_CHILDREN = text("""
    select y.run_id from queuecumber.children c
    join queuecumber.runs y on c.child=y.run_id
    where c.parent=:run and y.namespace=:ns and y.tenant=:tenant
      and y.status in ('FAILED','TIMED_OUT')
""")


def _params(key: RunKey) -> dict[str, str]:
    return {"ns": key.namespace, "tenant": key.tenant, "run": key.run_id}


def _normalize_dsn(dsn: str) -> str:
    scheme, sep, rest = dsn.partition("://")
    if sep and scheme.startswith(("postgresql+", "postgres+")):
        return f"postgresql://{rest}"
    return dsn


def _derive_listen_dsn(engine: AsyncEngine) -> str | None:
    url = getattr(engine, "url", None)
    if not isinstance(url, URL):
        return None
    if url.get_backend_name() != "postgresql":
        return None
    return url.set(drivername="postgresql").render_as_string(hide_password=False)


class _RunListener:
    """Share one dedicated AUTOCOMMIT LISTEN connection across concurrent waiters."""

    def __init__(self, dsn: str) -> None:
        self._dsn = dsn
        self._waiters: dict[str, set[asyncio.Event]] = {}
        self._loop: asyncio.AbstractEventLoop | None = None
        self._task: asyncio.Task[None] | None = None
        self._ready: asyncio.Event | None = None
        self._conn: psycopg.AsyncConnection[Any] | None = None
        self._connected = False
        self._unsupported = False
        self._closed = False
        self._retry_after = 0.0

    def sync_loop(self, loop: asyncio.AbstractEventLoop) -> None:
        if self._loop is None:
            self._loop = loop
            return
        if self._loop is not loop:
            # Drop stale task/connection references bound to a previous loop.
            self._loop = loop
            self._task = None
            self._ready = None
            self._conn = None
            self._connected = False
            self._waiters.clear()

    def register(self, run_id: str) -> asyncio.Event:
        event = asyncio.Event()
        self._waiters.setdefault(run_id, set()).add(event)
        return event

    def unregister(self, run_id: str, event: asyncio.Event) -> None:
        events = self._waiters.get(run_id)
        if events is None:
            return
        events.discard(event)
        if not events:
            del self._waiters[run_id]

    def _wake_run(self, run_id: str) -> None:
        events = self._waiters.get(run_id)
        if events:
            for event in list(events):
                event.set()

    def _wake_all(self) -> None:
        for events in list(self._waiters.values()):
            for event in list(events):
                event.set()

    async def ensure_subscribed(self) -> bool:
        if self._closed or self._unsupported:
            return False
        if self._connected and self._task is not None and not self._task.done():
            return True
        loop = asyncio.get_running_loop()
        if self._task is None or self._task.done():
            if loop.time() < self._retry_after:
                return False
            self._ready = asyncio.Event()
            self._task = loop.create_task(
                self._run(),
                name="queuecumber-run-listener",
            )
        ready = self._ready
        if ready is None:
            return False
        await ready.wait()
        return self._connected

    async def _connect_and_listen(self) -> psycopg.AsyncConnection[Any]:
        async with asyncio.timeout(_CONNECT_TIMEOUT_SECONDS):
            conn = await psycopg.AsyncConnection.connect(
                self._dsn,
                autocommit=True,
                connect_timeout=max(1, int(_CONNECT_TIMEOUT_SECONDS)),
            )
            await conn.execute("LISTEN qc_run_done")
            return conn

    async def _listen_once(self) -> bool:
        """Connect, subscribe, and drain notifications until disconnect.

        Return True if the listener should retry after backoff, False to stop.
        """
        conn: psycopg.AsyncConnection[Any] | None = None
        ready = self._ready
        try:
            conn = await self._connect_and_listen()
            self._conn = conn
            self._connected = True
            self._retry_after = 0.0
            if ready is not None and not ready.is_set():
                ready.set()
            # Re-check waiters that may have raced with a disconnect gap.
            self._wake_all()
            async for notify in conn.notifies():
                if notify.channel == _RUN_DONE_CHANNEL:
                    self._wake_run(notify.payload)
        except asyncio.CancelledError:
            raise
        except psycopg.errors.NotSupportedError:
            _LOG.warning(
                "PostgreSQL LISTEN %s is not supported; falling back to polling",
                _RUN_DONE_CHANNEL,
            )
            self._unsupported = True
            return False
        except (psycopg.Error, OSError) as exc:
            return self._handle_disconnect(exc, ready)
        else:
            return not self._closed
        finally:
            await self._cleanup_connection(conn)

    def _handle_disconnect(
        self,
        exc: BaseException,
        ready: asyncio.Event | None,
    ) -> bool:
        if ready is not None and not ready.is_set():
            _LOG.debug(
                "PostgreSQL LISTEN %s unavailable (%s); falling back to polling",
                _RUN_DONE_CHANNEL,
                exc,
            )
            self._retry_after = (
                asyncio.get_running_loop().time() + _RECONNECT_COOLDOWN_SECONDS
            )
            return False
        _LOG.debug(
            "PostgreSQL LISTEN %s disconnected (%s); reconnecting",
            _RUN_DONE_CHANNEL,
            exc,
        )
        return True

    async def _cleanup_connection(
        self,
        conn: psycopg.AsyncConnection[Any] | None,
    ) -> None:
        was_connected = self._connected
        self._connected = False
        self._conn = None
        if conn is not None:
            with suppress(psycopg.Error, OSError):
                await conn.close()
        if was_connected:
            self._wake_all()

    async def _run(self) -> None:
        backoff = _INITIAL_BACKOFF_SECONDS
        ready = self._ready
        try:
            while not self._closed:
                # Reset backoff once a session completes after subscribing.
                retry = await self._listen_once()
                if not retry or self._closed:
                    return
                await asyncio.sleep(backoff)
                backoff = min(backoff * 2, _MAX_BACKOFF_SECONDS)
        finally:
            self._connected = False
            self._conn = None
            if ready is not None and not ready.is_set():
                ready.set()
            self._wake_all()

    async def aclose(self) -> None:
        self._closed = True
        task = self._task
        self._task = None
        self._connected = False
        self._ready = None
        if (
            task is not None
            and not task.done()
            and self._loop is asyncio.get_running_loop()
        ):
            task.cancel()
            with suppress(asyncio.CancelledError):
                await task
        conn = self._conn
        self._conn = None
        if conn is not None:
            with suppress(psycopg.Error, OSError):
                await conn.close()
        self._wake_all()


class Postgres:
    """Use a caller-owned async engine. The client never disposes the pool."""

    def __init__(
        self,
        engine: AsyncEngine,
        *,
        listen_dsn: str | None = None,
        listen: bool = True,
    ) -> None:
        """Retain the caller-owned engine and optional direct LISTEN DSN.

        Pass a direct ``listen_dsn`` when ``engine`` routes through a
        transaction-mode pooler such as PgBouncer (or set ``listen=False``
        to use adaptive polling).
        """
        self.engine = engine
        self._listen_enabled = listen
        self._listen_dsn = (
            _normalize_dsn(listen_dsn)
            if listen_dsn is not None
            else _derive_listen_dsn(engine)
        )
        self._listener: _RunListener | None = None

    async def aclose(self) -> None:
        """Close the shared LISTEN connection if one was opened."""
        listener = self._listener
        if listener is not None:
            await listener.aclose()

    async def execute(
        self,
        operation: str,
        request: dict[str, Any],
        *,
        session: object | None = None,
    ) -> Any:  # noqa: ANN401 - PostgreSQL returns command-specific JSON.
        """Apply a journal command in the supplied or a new transaction."""
        params = {"op": operation, "request": encode(request).decode()}
        if session is not None:
            if not isinstance(session, AsyncSession):
                msg = "PostgreSQL requires an AsyncSession"
                raise TypeError(msg)
            return (await session.execute(_APPLY, params)).scalar_one()
        async with self.engine.begin() as conn:
            return (await conn.execute(_APPLY, params)).scalar_one()

    async def workflow(self, key: RunKey) -> str:
        """Look up the registered workflow for a scoped run."""
        async with self.engine.connect() as conn:
            return (await conn.execute(_WORKFLOW, _params(key))).scalar_one()

    async def result(self, key: RunKey) -> tuple[str, Any]:
        """Read the stored state and serialized result."""
        async with self.engine.connect() as raw_conn:
            conn = await raw_conn.execution_options(isolation_level="AUTOCOMMIT")
            status, value = (await conn.execute(_RESULT, _params(key))).one()
            return status, value

    @asynccontextmanager
    async def listen_run(self, run_id: str) -> AsyncGenerator[asyncio.Event | None]:
        """Subscribe to terminal notifications for one run on a shared connection."""
        if not self._listen_enabled or self._listen_dsn is None:
            yield None
            return
        if self._listener is None:
            self._listener = _RunListener(self._listen_dsn)
        listener = self._listener
        listener.sync_loop(asyncio.get_running_loop())
        event = listener.register(run_id)
        try:
            subscribed = await listener.ensure_subscribed()
            if not subscribed:
                listener.unregister(run_id, event)
                yield None
                return
            yield event
        finally:
            listener.unregister(run_id, event)

    @asynccontextmanager
    async def result_poller(
        self,
    ) -> AsyncGenerator[Callable[[RunKey], Awaitable[tuple[str, Any]]]]:
        """Hold one autocommit connection for bounded fast-phase result polling."""
        async with self.engine.connect() as raw_conn:
            conn = await raw_conn.execution_options(isolation_level="AUTOCOMMIT")

            async def read(key: RunKey) -> tuple[str, Any]:
                status, value = (await conn.execute(_RESULT, _params(key))).one()
                return status, value

            yield read

    async def child_summary(self, key: RunKey) -> dict[str, int]:
        """Count children grouped by their current state."""
        async with self.engine.connect() as conn:
            rows = await conn.execute(_CHILD_SUMMARY, _params(key))
            return dict(rows.all())

    async def failed_children(self, key: RunKey) -> list[str]:
        """List child IDs eligible for a failed-only rerun."""
        async with self.engine.connect() as conn:
            rows = await conn.execute(_FAILED_CHILDREN, _params(key))
            return [str(run_id) for run_id in rows.scalars()]
