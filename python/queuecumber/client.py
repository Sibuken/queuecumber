# SPDX-FileCopyrightText: Queuecumber contributors

"""Submit and observe workflows through a scoped backend."""

from __future__ import annotations

import asyncio
from typing import TYPE_CHECKING, Any, Protocol, Unpack, runtime_checkable

from ._submission import Submission
from .activity import InputT, T, WorkflowFailed
from .backend import Backend, RunKey
from .codec import schema_id, typed
from .scheduling import ScheduleOptions, schedule_definition

if TYPE_CHECKING:
    from collections.abc import Awaitable, Callable, Sequence
    from contextlib import AbstractAsyncContextManager

    from sqlalchemy.ext.asyncio import AsyncEngine

    from .app import App
    from .backend import ClientCommand
    from .workflow import Handler

_FAST_POLL_SECONDS = 0.005
_FAST_PHASE_SECONDS = 0.3
_SLOW_POLL_SECONDS = 0.05
_LISTEN_FALLBACK_SECONDS = 1.0


@runtime_checkable
class _ListenBackend(Protocol):
    def listen_run(
        self,
        run_id: str,
    ) -> AbstractAsyncContextManager[asyncio.Event | None]: ...


@runtime_checkable
class _FastPollBackend(Protocol):
    def result_poller(
        self,
    ) -> AbstractAsyncContextManager[
        Callable[[RunKey], Awaitable[tuple[str, Any]]]
    ]: ...


class RunHandle[T]:
    """Read a durable run using its registered output schema."""

    def __init__(self, client: Client, run_id: str, output: type) -> None:
        """Bind the run ID and output schema to the scoped client."""
        self.client = client
        self.run_id = run_id
        self.output = output
        self._wait_modes: set[str] | None = None

    async def _read(self) -> tuple[str, Any]:
        self.client.check("read", self.run_id)
        return await self.client.backend.result(
            RunKey(self.client.namespace, self.client.tenant, self.run_id),
        )

    def _raise_if_failed(self, state: str, value: Any) -> None:  # noqa: ANN401
        if state in ("FAILED", "CANCELLED", "TIMED_OUT", "NON_DETERMINISTIC"):
            raise WorkflowFailed(state, value)

    async def status(self) -> str:
        """Read the current state without waiting for completion."""
        return (await self._read())[0]

    async def _poll_until(
        self,
        key: RunKey,
        read: Callable[[RunKey], Awaitable[tuple[str, Any]]],
        *,
        deadline: float | None,
        interval: float,
        skip_first_check: bool = False,
    ) -> tuple[bool, Any]:
        skip = skip_first_check
        while True:
            if skip:
                skip = False
            else:
                self.client.check("read", self.run_id)
            state, value = await read(key)
            if state == "SUCCEEDED":
                return True, typed(self.output, value, decode=True)
            self._raise_if_failed(state, value)
            if deadline is not None and asyncio.get_running_loop().time() >= deadline:
                return False, None
            if self._wait_modes is not None:
                self._wait_modes.add("polling")
            await asyncio.sleep(interval)

    # Public deadline enforced by asyncio.timeout.
    async def result(self, timeout: float | None = None) -> T:  # noqa: ASYNC109
        """Wait for a typed result until the run closes or the local wait expires."""
        async with asyncio.timeout(timeout):
            key = RunKey(self.client.namespace, self.client.tenant, self.run_id)
            backend = self.client.backend
            if isinstance(backend, _ListenBackend):
                self.client.check("read", self.run_id)
                async with backend.listen_run(key.run_id) as event:
                    if event is not None:
                        while True:
                            event.clear()
                            state, value = await self.client.backend.result(key)
                            if state == "SUCCEEDED":
                                return typed(self.output, value, decode=True)
                            self._raise_if_failed(state, value)
                            # Poll through connection setup and reconnect gaps.
                            connected = getattr(backend, "_listen_connected", True)
                            interval = (
                                _LISTEN_FALLBACK_SECONDS
                                if connected
                                else _SLOW_POLL_SECONDS
                            )
                            try:
                                await asyncio.wait_for(event.wait(), timeout=interval)
                            except TimeoutError:
                                if self._wait_modes is not None:
                                    self._wait_modes.add("polling")
                            else:
                                if self._wait_modes is not None:
                                    self._wait_modes.add("LISTEN")
                            self.client.check("read", self.run_id)
                return await self._poll(key, already_checked=True)
            return await self._poll(key)

    async def _poll(self, key: RunKey, *, already_checked: bool = False) -> T:
        deadline = asyncio.get_running_loop().time() + _FAST_PHASE_SECONDS
        backend = self.client.backend
        if isinstance(backend, _FastPollBackend):
            async with backend.result_poller() as read:
                done, value = await self._poll_until(
                    key,
                    read,
                    deadline=deadline,
                    interval=_FAST_POLL_SECONDS,
                    skip_first_check=already_checked,
                )
        else:
            done, value = await self._poll_until(
                key,
                self.client.backend.result,
                deadline=deadline,
                interval=_FAST_POLL_SECONDS,
                skip_first_check=already_checked,
            )
        if done:
            return value
        _, value = await self._poll_until(
            key,
            self.client.backend.result,
            deadline=None,
            interval=_SLOW_POLL_SECONDS,
        )
        return value


class Client(Submission):
    """Submit commands and read results from one scoped backend."""

    def __init__(  # noqa: PLR0913 - Keep the documented keyword options explicit.
        self,
        app: App,
        namespace: str,
        tenant_id: str,
        engine: AsyncEngine | None = None,
        *,
        backend: Backend | None = None,
        authorize: Callable[[str, str, str, str], bool] | None = None,
        listen_dsn: str | None = None,
        listen: bool = True,
    ) -> None:
        """Select one storage backend and the optional authorization callback."""
        super().__init__(app, namespace, tenant_id, authorize=authorize)
        if engine is not None and backend is not None:
            msg = "Pass either engine or backend"
            raise TypeError(msg)
        if backend is None:
            if engine is None:
                msg = "A backend or PostgreSQL engine is required"
                raise TypeError(msg)
            try:
                # Load optional dependencies only when requested.
                from .postgres import Postgres  # noqa: PLC0415
            except ModuleNotFoundError as exc:
                if exc.name != "sqlalchemy":
                    raise
                msg = "Install queuecumber[postgres] to use a PostgreSQL engine"
                raise ImportError(msg) from exc
            backend = Postgres(engine, listen_dsn=listen_dsn, listen=listen)
        elif listen_dsn is not None or not listen:
            msg = "Pass listen options only with a PostgreSQL engine"
            raise TypeError(msg)
        self.backend = backend

    async def aclose(self) -> None:
        """Release any background listener resources owned by the backend."""
        close = getattr(self.backend, "aclose", None)
        if close is not None:
            await close()

    @property
    def engine(self) -> AsyncEngine:
        """Return the engine if the backend supports SQLAlchemy."""
        engine = getattr(self.backend, "engine", None)
        if engine is None:
            msg = "This backend does not expose a SQLAlchemy engine"
            raise AttributeError(msg)
        return engine

    def _key(self, run_id: str) -> RunKey:
        return RunKey(self.namespace, self.tenant, run_id)

    # The caller selects the command and its result type.
    async def _apply(self, op: ClientCommand, run_id: str, **data: object) -> Any:  # noqa: ANN401
        self.check(op, run_id)
        return await self.backend.execute(
            op,
            dict(run=run_id, namespace=self.namespace, tenant=self.tenant, **data),
        )

    async def schedule(
        self,
        name: str,
        workflow: Handler,
        value: object,
        **options: Unpack[ScheduleOptions],
    ) -> bool:
        """Apply a schedule for this tenant in the journal."""
        self.check("schedule", name)
        if self.app.handlers.get(workflow.name) is not workflow:
            msg = "workflow"
            raise ValueError(msg)
        definition = schedule_definition(
            name,
            workflow,
            value,
            namespace=self.namespace,
            tenant=self.tenant,
            **options,
        )
        return await self._schedule("schedule", name, definition=definition)

    # Keep existing positional calls valid.
    async def pause_schedule(self, name: str, paused: bool = True) -> bool:  # noqa: FBT001, FBT002
        """Pause future starts or resume a paused schedule."""
        self.check("pause_schedule", name)
        return await self._schedule("pause_schedule", name, paused=paused)

    async def _schedule(self, op: ClientCommand, name: str, **fields: object) -> bool:
        data = dict(name=name, namespace=self.namespace, tenant=self.tenant, **fields)
        return await self.backend.execute(op, data)

    async def get_run(self, run_id: str) -> RunHandle[Any]:
        """Resolve a run and recover its output type from the registry."""
        self.check("read", run_id)
        name = await self.backend.workflow(self._key(run_id))
        return RunHandle(self, run_id, self.app.handlers[name].output)

    async def summary(self, run_id: str) -> dict[str, int]:
        """Count child runs by status."""
        await self.get_run(run_id)
        return await self.backend.child_summary(self._key(run_id))

    async def signal(self, run_id: str, value: object, *, signal_id: str) -> int:
        """Deliver a typed signal and return its sequence number."""
        schema = type(value)
        return await self._apply(
            "signal",
            run_id,
            id=signal_id,
            schema=schema_id(schema),
            value=typed(schema, value),
        )

    # Public deadline enforced by asyncio.timeout.
    async def cancel(self, run_id: str, *, timeout: float | None = None) -> bool:  # noqa: ASYNC109
        """Request cancellation within the caller's time budget."""
        async with asyncio.timeout(timeout):
            return await self._apply("cancel", run_id)

    async def resume(
        self,
        run_id: str,
        *,
        step: str,
        revision: int,
        reason: str,
        decision: str,
    ) -> bool:
        """Retry a stopped compensation at the observed revision."""
        return await self._apply(
            "resume",
            run_id,
            step=step,
            revision=revision,
            reason=reason,
            decision=decision,
        )

    async def rerun(
        self,
        run_id: str,
        *,
        idempotency_key: str,
        reason: str,
        failed_only: bool = False,
    ) -> RunHandle[Any]:
        """Start a new run for the original request or its failed children."""
        self.check("rerun", run_id)
        if failed_only:
            for child in await self.backend.failed_children(self._key(run_id)):
                self.check("rerun", child)
        target = await self._apply(
            "rerun",
            run_id,
            key=idempotency_key,
            reason=reason,
            failed_only=failed_only,
        )
        return await self.get_run(target)

    async def start(  # noqa: PLR0913 - Keep the documented keyword options explicit.
        self,
        workflow: Handler[InputT, T],
        request: InputT,
        *,
        workflow_id: str | None = None,
        idempotency_key: str | None = None,
        session: object | None = None,
        request_ttl: float | None = None,
    ) -> RunHandle[T]:
        """Submit a workflow and return a handle to the accepted run."""
        j = self.start_request(
            workflow,
            request,
            workflow_id=workflow_id,
            idempotency_key=idempotency_key,
            request_ttl=request_ttl,
        )
        run = await self.backend.execute("start", j, session=session)
        return RunHandle(self, run, workflow.output)

    async def start_many(
        self,
        workflow: Handler[InputT, T],
        requests: Sequence[InputT],
        *,
        idempotency_keys: Sequence[str] | None = None,
        session: object | None = None,
    ) -> list[RunHandle[T]]:
        """Submit independent runs atomically and return handles in input order.

        Supply one stable key per input for safe retries. With a caller-owned
        transaction the handles remain provisional until the surrounding commit.
        """
        if isinstance(requests, (str, bytes, bytearray)) or isinstance(
            idempotency_keys,
            (str, bytes, bytearray),
        ):
            msg = "Pass a sequence of requests and a sequence of keys"
            raise TypeError(msg)
        if idempotency_keys is not None and (
            len(idempotency_keys) != len(requests)
            or any(not isinstance(key, str) or not key for key in idempotency_keys)
        ):
            msg = "Expected one nonempty idempotency key per request"
            raise ValueError(msg)
        if not requests:
            return []
        items = [
            self.start_request(
                workflow,
                request,
                idempotency_key=idempotency_keys[i]
                if idempotency_keys is not None
                else None,
            )
            for i, request in enumerate(requests)
        ]
        runs = await self.backend.execute(
            "start_many",
            {"namespace": self.namespace, "tenant": self.tenant, "items": items},
            session=session,
        )
        if (
            not isinstance(runs, list)
            or len(runs) != len(items)
            or not all(isinstance(run, str) and run for run in runs)
        ):
            msg = "Incomplete start_many response"
            raise RuntimeError(msg)
        return [RunHandle(self, run, workflow.output) for run in runs]
