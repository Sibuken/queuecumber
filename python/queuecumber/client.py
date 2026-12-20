# SPDX-FileCopyrightText: Queuecumber contributors

"""Submit and observe workflows through a scoped backend."""

from __future__ import annotations

import asyncio
import json
from typing import TYPE_CHECKING, Any, Unpack
from uuid import uuid4

from .activity import InputT, T, WorkflowFailed
from .backends import Backend, RunKey
from .codec import encode, schema_id, typed
from .scheduling import ScheduleOptions, schedule_definition
from .workflow import Handler

if TYPE_CHECKING:
    from collections.abc import Callable

    from sqlalchemy.ext.asyncio import AsyncEngine, AsyncSession

    from .app import App


class RunHandle[T]:
    """Read a durable run using its registered output schema."""

    def __init__(self, client: Client, run_id: str, output: type) -> None:
        """Bind the run ID and output schema to the scoped client."""
        self.client = client
        self.run_id = run_id
        self.output = output

    async def _read(self) -> tuple[str, Any]:
        self.client.check("read", self.run_id)
        return await self.client.backend.result(
            RunKey(self.client.namespace, self.client.tenant, self.run_id),
        )

    async def status(self) -> str:
        """Read the current state without waiting for completion."""
        return (await self._read())[0]

    # Public deadline enforced by asyncio.timeout.
    async def result(self, timeout: float | None = None) -> T:  # noqa: ASYNC109
        """Poll for a typed result until the run closes or the local wait expires."""
        async with asyncio.timeout(timeout):
            while True:
                state, value = await self._read()
                if state == "SUCCEEDED":
                    return typed(self.output, value, decode=True)
                if state in ("FAILED", "CANCELLED", "TIMED_OUT", "NON_DETERMINISTIC"):
                    raise WorkflowFailed(state, value)
                await asyncio.sleep(0.05)


class Client:
    """Scope backend operations to a namespace and tenant."""

    def __init__(  # noqa: PLR0913 - Keep the documented keyword options explicit.
        self,
        app: App,
        namespace: str,
        tenant_id: str,
        engine: AsyncEngine | None = None,
        *,
        backend: Backend | None = None,
        authorize: Callable[[str, str, str, str], bool] | None = None,
    ) -> None:
        """Select one storage backend and the optional authorization callback."""
        self.app = app
        self.namespace = namespace
        self.tenant = tenant_id
        if engine is not None and backend is not None:
            msg = "Pass either engine or backend"
            raise TypeError(msg)
        if backend is None:
            if engine is None:
                msg = "A backend or PostgreSQL engine is required"
                raise TypeError(msg)
            try:
                # Load optional dependencies only when requested.
                from .backends.postgresql import PostgreSQLBackend  # noqa: PLC0415
            except ModuleNotFoundError as exc:
                if exc.name != "sqlalchemy":
                    raise
                msg = "Install queuecumber[postgres] to use a PostgreSQL engine"
                raise ImportError(msg) from exc
            backend = PostgreSQLBackend(engine)
        self.backend = backend
        self.authorize = authorize

    @property
    def engine(self) -> AsyncEngine:
        """Expose the engine for existing PostgreSQL callers."""
        engine = getattr(self.backend, "engine", None)
        if engine is None:
            msg = "This backend does not expose a SQLAlchemy engine"
            raise AttributeError(msg)
        return engine

    def _key(self, run_id: str) -> RunKey:
        return RunKey(self.namespace, self.tenant, run_id)

    def check(self, action: str, target: str) -> None:
        """Reject operations outside the caller's authorization scope."""
        if self.authorize and not self.authorize(
            self.namespace,
            self.tenant,
            action,
            target,
        ):
            raise PermissionError(action)

    # The caller selects the command and its result type.
    async def _apply(self, op: str, run_id: str, **data: object) -> Any:  # noqa: ANN401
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
        """Apply a schedule for this tenant through the backend."""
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

    async def _schedule(self, op: str, name: str, **fields: object) -> bool:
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

    def start_request(
        self,
        workflow: Handler[InputT, T],
        request: InputT,
        *,
        workflow_id: str | None = None,
        idempotency_key: str | None = None,
        request_ttl: float | None = None,
    ) -> dict[str, Any]:
        """Prepare a validated start command without writing it to storage."""
        if (
            not isinstance(workflow, Handler)
            or workflow.kind != "workflow"
            or self.app.handlers.get(workflow.name) is not workflow
        ):
            msg = "registered workflow required"
            raise TypeError(msg)
        self.check("start", workflow.name)
        data = encode(typed(workflow.input, request))
        if len(data) > 4 << 20:
            msg = "input too large"
            raise ValueError(msg)
        run = str(uuid4())
        j: dict[str, Any] = {
            "namespace": self.namespace,
            "tenant": self.tenant,
            "workflow": workflow.name,
            "registration": workflow.registration,
            "key": idempotency_key or run,
            "run": run,
            "input": json.loads(data),
            "workflow_id": workflow_id,
        }
        if workflow.deduplication_key:
            key = workflow.deduplication_key(request)
            if key is not None:
                j["dedup"] = json.loads(encode(key))
        if request_ttl is not None:
            j["ttl_ms"] = round(request_ttl * 1000)
        return j

    async def start(  # noqa: PLR0913 - Keep the documented keyword options explicit.
        self,
        workflow: Handler[InputT, T],
        request: InputT,
        *,
        workflow_id: str | None = None,
        idempotency_key: str | None = None,
        session: AsyncSession | None = None,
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
