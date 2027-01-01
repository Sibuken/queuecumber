# SPDX-FileCopyrightText: Queuecumber contributors

"""Submit and observe workflows through a scoped backend."""

from __future__ import annotations

import asyncio
from typing import TYPE_CHECKING, Any, Protocol, Unpack, runtime_checkable

from .activity import InputT, T, WorkflowFailed
from .backend import Backend, RunKey
from .codec import decode_recorded, schema_id, typed
from .operation_reads import OperationReads, check_result
from .routing import ActiveRunNotFound, AmbiguousActiveRun, WorkflowRouting
from .scheduling import ScheduleOptions, schedule_definition

if TYPE_CHECKING:
    from collections.abc import Awaitable, Callable, Sequence
    from contextlib import AbstractAsyncContextManager

    from sqlalchemy.ext.asyncio import AsyncEngine

    from ._subscriptions import SubscriptionClient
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
        self._binding: tuple[RunKey, str] | None = None

    async def _authorize(self, key: RunKey, *, result: bool) -> None:
        self.client.check("read", key.run_id)
        if self.client.authorize is None:
            return
        # A manually constructed handle has no trusted workflow name. Cache
        # the scoped identity only, never the authorization decision.
        if self._binding is None or self._binding[0] != key:
            self._binding = key, await self.client.backend.workflow(key)
        name = self._binding[1]
        if result:
            check_result(self.client, name)
        else:
            self.client.check("read_workflow", name)

    def _raise_if_failed(self, state: str, value: Any) -> None:  # noqa: ANN401
        if state in ("FAILED", "CANCELLED", "TIMED_OUT", "NON_DETERMINISTIC"):
            raise WorkflowFailed(state, value)

    async def status(self) -> str:
        """Read the current state without waiting for completion."""
        key = RunKey(self.client.namespace, self.client.tenant, self.run_id)
        await self._authorize(key, result=False)
        return (await self.client.backend.result(key))[0]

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
                await self._authorize(key, result=True)
            state, value = await read(key)
            if state == "SUCCEEDED":
                return True, decode_recorded(self.output, value)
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
                await self._authorize(key, result=True)
                async with backend.listen_run(key.run_id) as event:
                    if event is not None:
                        while True:
                            event.clear()
                            state, value = await self.client.backend.result(key)
                            if state == "SUCCEEDED":
                                return decode_recorded(self.output, value)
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
                            await self._authorize(key, result=True)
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


class Client(OperationReads):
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

    @property
    def subscriptions(self) -> SubscriptionClient:
        """Manage native event readers under the explicit authorization policy."""
        from ._subscriptions import SubscriptionClient  # noqa: PLC0415

        return SubscriptionClient(self)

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

    def _handle(self, run_id: str, workflow: Handler[Any, T]) -> RunHandle[T]:
        handle: RunHandle[T] = RunHandle(self, run_id, workflow.output)
        if self.authorize is not None:
            # Only the client can seed an identity from a trusted submission or lookup.
            handle._binding = self._key(run_id), workflow.name  # noqa: SLF001
        return handle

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
        self.check("read_workflow", name)
        return self._handle(run_id, self.app.handlers[name])

    def _routing(self) -> WorkflowRouting:
        if not isinstance(self.backend, WorkflowRouting):
            msg = "This backend does not support workflow ID routing"
            raise NotImplementedError(msg)
        return self.backend

    def _address(self, workflow_id: str) -> dict[str, Any]:
        if not isinstance(workflow_id, str) or not workflow_id:
            msg = "Expected a nonempty workflow_id"
            raise ValueError(msg)
        return {
            "namespace": self.namespace,
            "tenant": self.tenant,
            "workflow_id": workflow_id,
        }

    async def _target(
        self,
        request: dict[str, Any],
        action: str,
    ) -> tuple[str, str] | None:
        targets = await self._routing().workflow_targets(request)
        for run_id, name in targets:
            self.check(action, run_id)
            if action == "read":
                self.check("read_workflow", name)
        if len(targets) > 1:
            raise AmbiguousActiveRun(request["workflow_id"])
        return targets[0] if targets else None

    async def get_active_run(self, *, workflow_id: str) -> RunHandle[Any] | None:
        """Find the only open run at this address, or return None."""
        target = await self._target(self._address(workflow_id), "read")
        if target is None:
            return None
        run_id, name = target
        return self._handle(run_id, self.app.handlers[name])

    async def signal_by_workflow_id(
        self,
        *,
        workflow_id: str,
        value: object,
        signal_id: str,
        expected_run_id: str | None = None,
    ) -> int:
        """Deliver once per scoped address and signal ID within receipt retention."""
        request = self._address(workflow_id)
        if not isinstance(signal_id, str) or not signal_id:
            msg = "Expected a nonempty signal_id"
            raise ValueError(msg)
        request["id"] = signal_id
        if self.authorize is not None:
            # Run application policy outside the write transaction. The journal
            # must check this independent guard even on an acknowledged retry.
            target = await self._target(request, "signal")
            if target is None:
                raise ActiveRunNotFound(workflow_id)
            request["authorized_run"] = target[0]
        schema = type(value)
        request.update(
            schema=schema_id(schema),
            value=typed(schema, value),
            expected_run_id=expected_run_id,
        )
        return await self._routing().route_signal(request)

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
        decision: str,
    ) -> bool:
        """Retry a stopped compensation at the observed revision."""
        return await self._apply(
            "resume",
            run_id,
            step=step,
            revision=revision,
            decision=decision,
        )

    async def rerun(
        self,
        run_id: str,
        *,
        idempotency_key: str,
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
        return self._handle(run, workflow)

    async def start_many(
        self,
        workflow: Handler[InputT, T],
        requests: Sequence[InputT],
        *,
        idempotency_keys: Sequence[str] | None = None,
        workflow_ids: Sequence[str | None] | None = None,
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
        if workflow_ids is not None and (
            isinstance(workflow_ids, (str, bytes, bytearray))
            or len(workflow_ids) != len(requests)
            or any(
                key is not None and (not isinstance(key, str) or not key)
                for key in workflow_ids
            )
        ):
            msg = "Expected one nonempty workflow ID or None per request"
            raise ValueError(msg)
        if not requests:
            return []
        items = [
            self.start_request(
                workflow,
                request,
                workflow_id=workflow_ids[i] if workflow_ids is not None else None,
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
        return [self._handle(run, workflow) for run in runs]
