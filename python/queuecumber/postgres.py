# SPDX-FileCopyrightText: Queuecumber contributors

"""PostgreSQL implementation of the workflow client contract."""

import asyncio
import logging
from collections.abc import AsyncGenerator, Awaitable, Callable  # noqa: TC003 - Public runtime annotations.
from contextlib import asynccontextmanager, suppress
from typing import Any

import psycopg
from sqlalchemy import URL, text
from sqlalchemy.exc import DBAPIError
from sqlalchemy.ext.asyncio import AsyncEngine, AsyncSession

from queuecumber.backend import RunKey  # noqa: TC001 - Public runtime annotations.
from queuecumber.codec import encode
from queuecumber.operation_reads import OperationReadError
from queuecumber.routing import (
    ActiveRunNotFound,
    AmbiguousActiveRun,
    RunChanged,
    RunNotSignalable,
    SignalConflict,
)

_LOG = logging.getLogger(__name__)
_RUN_DONE_CHANNEL = "qc_run_done"
_CONNECT_TIMEOUT_SECONDS = 5.0
_INITIAL_BACKOFF_SECONDS = 0.05
_MAX_BACKOFF_SECONDS = 2.0
_RECONNECT_COOLDOWN_SECONDS = 5.0

_APPLY = text("select queuecumber.apply(:op, cast(:request as jsonb))")
_START_MANY = text("""
    select jsonb_agg(queuecumber.apply('start', item) order by position)
    from jsonb_array_elements(cast(:request as jsonb)->'items')
         with ordinality as batch(item,position)
""")
_TARGETS = text("""
    select recipient::text, handler
    from queuecumber.workflow_targets(cast(:request as jsonb))
""")
_ROUTE = text("select queuecumber.route_signal(cast(:request as jsonb))")
_ROUTE_ERRORS = {
    "missing": ActiveRunNotFound,
    "ambiguous": AmbiguousActiveRun,
    "changed": RunChanged,
    "unavailable": RunNotSignalable,
    "conflict": SignalConflict,
}
_LINKS = """
    select k.workflow,k.run_id::text as run_id,k.key,
           case when isfinite(k.expires_at) then k.expires_at end as expires_at,
           coalesce(k.expires_at<=statement_timestamp(),false) as expired,
           r.run_id is not null as run_available
    from queuecumber.request_keys k left join queuecumber.runs r
      on (r.namespace,r.tenant,r.workflow,r.run_id)
         =(k.namespace,k.tenant,k.workflow,k.run_id)
    where k.namespace=:ns and k.tenant=:tenant and not (k.request ? 'source')
"""
_HISTORY = """
    select run_id::text as run_id,workflow,workflow_id,status,submitted_at
    from queuecumber.runs
    where namespace=:ns and tenant=:tenant and workflow_id=:address
      and hashtextextended(workflow_id,0)=hashtextextended(:address,0)
"""
_ORDER = " order by submitted_at desc,runs.run_id desc limit :size"
_READS = {
    "find": text(
        _LINKS
        + " and k.key=:key and k.workflow=any(cast(:names as text[]))"
        + " order by k.workflow",
    ),
    "keys": text(_LINKS + " and k.run_id=:run order by k.workflow,k.key"),
    "details": text("""
        select workflow,workflow_id,status,submitted_at,registration,input,result,
               result is not null as has_result,closed_at is not null as closed
        from queuecumber.runs where namespace=:ns and tenant=:tenant and run_id=:run
    """),
    "history": text(_HISTORY + _ORDER),
    "next": text(
        _HISTORY + " and (submitted_at,run_id)<(:stamp,cast(:run as uuid))" + _ORDER,
    ),
}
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
        self._conn: psycopg.AsyncConnection[Any] | None = None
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
            self._conn = None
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

    @property
    def connected(self) -> bool:
        return self._conn is not None

    def start(self) -> bool:
        if self._closed or self._unsupported:
            return False
        if self._task is None or self._task.done():
            loop = asyncio.get_running_loop()
            if loop.time() < self._retry_after:
                return False
            self._task = loop.create_task(
                self._run(),
                name="queuecumber-run-listener",
            )
        return True

    async def _listen_once(self) -> bool:
        """Drain notifications and report whether LISTEN succeeded this time."""
        conn: psycopg.AsyncConnection[Any] | None = None
        try:
            async with asyncio.timeout(_CONNECT_TIMEOUT_SECONDS):
                conn = await psycopg.AsyncConnection.connect(
                    self._dsn,
                    autocommit=True,
                    connect_timeout=max(1, int(_CONNECT_TIMEOUT_SECONDS)),
                )
                await conn.execute("LISTEN qc_run_done")
            self._conn = conn
            self._retry_after = 0.0
            # Re-read results that may have changed before LISTEN took effect.
            self._wake_all()
            async for notify in conn.notifies():
                if notify.channel == _RUN_DONE_CHANNEL:
                    self._wake_run(notify.payload)
        except psycopg.errors.NotSupportedError:
            _LOG.warning(
                "PostgreSQL LISTEN %s is not supported; falling back to polling",
                _RUN_DONE_CHANNEL,
            )
            self._unsupported = True
        except (psycopg.Error, OSError) as exc:
            _LOG.debug(
                "PostgreSQL LISTEN %s unavailable (%s)",
                _RUN_DONE_CHANNEL,
                exc,
            )
        finally:
            subscribed = self.connected
            self._conn = None
            if conn is not None:
                with suppress(psycopg.Error, OSError):
                    await conn.close()
            if subscribed:
                self._wake_all()
        return subscribed

    async def _run(self) -> None:
        backoff: float | None = None
        try:
            while not self._closed:
                subscribed = await self._listen_once()
                if self._closed or self._unsupported:
                    return
                if subscribed:
                    backoff = _INITIAL_BACKOFF_SECONDS
                elif backoff is None:
                    # Let a later request retry after an initial connection failure.
                    self._retry_after = (
                        asyncio.get_running_loop().time() + _RECONNECT_COOLDOWN_SECONDS
                    )
                    return
                await asyncio.sleep(backoff)
                backoff = min(backoff * 2, _MAX_BACKOFF_SECONDS)
        finally:
            self._wake_all()

    async def aclose(self) -> None:
        self._closed = True
        task = self._task
        self._task = None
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

    async def subscription_command(self, op: str, request: dict) -> dict:
        """Commit a scoped registry operation before returning its receipt."""
        statement = text(
            "select queuecumber.subscription_validate(cast(:request as jsonb))"
            if op == "validate"
            else "select queuecumber.subscription_control(:op,cast(:request as jsonb))",
        )
        try:
            async with self.engine.begin() as conn:
                return (
                    await conn.execute(
                        statement,
                        {"op": op, "request": encode(request).decode()},
                    )
                ).scalar_one()
        except DBAPIError as exc:
            if op == "validate" and getattr(exc.orig, "sqlstate", None) == "42883":
                message = "Subscription validation requires journal V18"
                raise NotImplementedError(message) from None
            raise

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
        statement = _START_MANY if operation == "start_many" else _APPLY
        params = {"op": operation, "request": encode(request).decode()}
        if session is not None:
            if not isinstance(session, AsyncSession):
                msg = "PostgreSQL requires an AsyncSession"
                raise TypeError(msg)
            return (await session.execute(statement, params)).scalar_one()
        async with self.engine.begin() as conn:
            return (await conn.execute(statement, params)).scalar_one()

    async def read_operations(
        self,
        query: str,
        params: dict[str, Any],
        *,
        session: object | None,
    ) -> list[dict[str, Any]]:
        """Use the caller's transaction and suppress database diagnostics."""
        if session is not None and not isinstance(session, AsyncSession):
            msg = "PostgreSQL requires an AsyncSession"
            raise TypeError(msg)
        statement = _READS[
            "next" if query == "history" and "stamp" in params else query
        ]
        try:
            if session is not None:
                # Isolate a denied SELECT without flushing pending ORM work
                # or rolling back the application's transaction.
                conn = await session.connection(bind_arguments={"clause": statement})
                async with conn.begin_nested():
                    rows = await conn.execute(statement, params)
            else:
                async with self.engine.connect() as conn:
                    rows = await conn.execute(statement, params)
            return [dict(row) for row in rows.mappings()]
        except Exception as exc:  # noqa: BLE001 - no driver diagnostics or bound values escape.
            denied = (
                isinstance(exc, DBAPIError)
                and getattr(exc.orig, "sqlstate", None) == "42501"
            )
        if denied:
            msg = "operation read"
            raise PermissionError(msg)
        msg = "Operation journal unavailable"
        raise OperationReadError(msg)

    async def workflow_targets(self, request: dict[str, Any]) -> list[tuple[str, str]]:
        """Look up scoped candidates for reads and authorization."""
        async with self.engine.connect() as conn:
            rows = await conn.execute(_TARGETS, {"request": encode(request).decode()})
            return [(run_id, name) for run_id, name in rows]

    async def route_signal(self, request: dict[str, Any]) -> int:
        """Commit a routed signal and its receipt together."""
        async with self.engine.begin() as conn:
            result = await conn.scalar(_ROUTE, {"request": encode(request).decode()})
            if isinstance(result, int):
                return result
            raise _ROUTE_ERRORS[result](request["workflow_id"])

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

    @property
    def _listen_connected(self) -> bool:
        return self._listener is not None and self._listener.connected

    @asynccontextmanager
    async def listen_run(self, run_id: str) -> AsyncGenerator[asyncio.Event | None]:
        """Register a waiter without blocking result reads on LISTEN setup."""
        if not self._listen_enabled or self._listen_dsn is None:
            yield None
            return
        if self._listener is None:
            self._listener = _RunListener(self._listen_dsn)
        listener = self._listener
        listener.sync_loop(asyncio.get_running_loop())
        if not listener.start():
            yield None
            return
        event = listener.register(run_id)
        try:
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
