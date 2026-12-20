from __future__ import annotations

import asyncio
import json
from typing import Any, Callable, Generic
from uuid import uuid4

from sqlalchemy import text
from sqlalchemy.ext.asyncio import AsyncEngine, AsyncSession

from .activity import InputT, T, WorkflowFailed
from .app import App
from .codec import encode, schema_id, typed
from .workflow import Handler


class RunHandle(Generic[T]):
    def __init__(self, client: Client, run_id: str, output: type):
        self.client = client
        self.run_id = run_id
        self.output = output

    async def _read(self):
        self.client.check("read", self.run_id)
        async with self.client.engine.connect() as c:
            return (
                await c.execute(
                    text(
                        "select status,result from queuecumber.runs where run_id=:run and namespace=:ns and tenant=:tenant"
                    ),
                    dict(
                        run=self.run_id,
                        ns=self.client.namespace,
                        tenant=self.client.tenant,
                    ),
                )
            ).one()

    async def status(self) -> str:
        return (await self._read())[0]

    async def result(self, timeout: float | None = None) -> T:
        async with asyncio.timeout(timeout):
            while True:
                state, value = await self._read()
                if state == "SUCCEEDED":
                    return typed(self.output, value, True)
                if state in ("FAILED", "CANCELLED", "TIMED_OUT", "NON_DETERMINISTIC"):
                    raise WorkflowFailed(state, value)
                await asyncio.sleep(0.05)


class Client:
    def __init__(
        self,
        app: App,
        namespace: str,
        tenant_id: str,
        engine: AsyncEngine,
        *,
        authorize: Callable[[str, str, str, str], bool] | None = None,
    ):
        self.app = app
        self.namespace = namespace
        self.tenant = tenant_id
        self.engine = engine
        self.authorize = authorize

    def check(self, action: str, target: str) -> None:
        if self.authorize and not self.authorize(
            self.namespace, self.tenant, action, target
        ):
            raise PermissionError(action)

    async def _apply(self, op: str, run_id: str, **data: Any) -> Any:
        self.check(op, run_id)
        async with self.engine.begin() as conn:
            return (
                await conn.execute(
                    text("select queuecumber.apply(:op,cast(:j as jsonb))"),
                    dict(
                        op=op,
                        j=encode(
                            dict(
                                run=run_id,
                                namespace=self.namespace,
                                tenant=self.tenant,
                                **data,
                            )
                        ).decode(),
                    ),
                )
            ).scalar_one()

    async def schedule(
        self, name: str, workflow: Handler, value: Any, **options: Any
    ) -> bool:
        from .scheduling import schedule_definition

        self.check("schedule", name)
        if self.app.handlers.get(workflow.name) is not workflow:
            raise ValueError("workflow")
        definition = schedule_definition(
            name,
            workflow,
            value,
            namespace=self.namespace,
            tenant=self.tenant,
            **options,
        )
        return await self._schedule("schedule", name, definition=definition)

    async def pause_schedule(self, name: str, paused: bool = True) -> bool:
        self.check("pause_schedule", name)
        return await self._schedule("pause_schedule", name, paused=paused)

    async def _schedule(self, op: str, name: str, **fields: Any) -> bool:
        data = dict(name=name, namespace=self.namespace, tenant=self.tenant, **fields)
        async with self.engine.begin() as conn:
            return (
                await conn.execute(
                    text("select queuecumber.apply(:op,cast(:j as jsonb))"),
                    dict(op=op, j=encode(data).decode()),
                )
            ).scalar_one()

    async def get_run(self, run_id: str) -> RunHandle[Any]:
        self.check("read", run_id)
        async with self.engine.connect() as conn:
            name = (
                await conn.execute(
                    text(
                        "select workflow from queuecumber.runs where namespace=:ns and tenant=:tenant and run_id=:run"
                    ),
                    dict(ns=self.namespace, tenant=self.tenant, run=run_id),
                )
            ).scalar_one()
        return RunHandle(self, run_id, self.app.handlers[name].output)

    async def summary(self, run_id: str) -> dict[str, int]:
        await self.get_run(run_id)
        async with self.engine.connect() as conn:
            rows = await conn.execute(
                text("""select y.status,count(*) from queuecumber.children c
             join queuecumber.runs y on y.run_id=c.child where c.parent=:run and y.namespace=:ns and y.tenant=:tenant group by y.status"""),
                dict(run=run_id, ns=self.namespace, tenant=self.tenant),
            )
            return {k: v for k, v in rows}

    async def signal(self, run_id: str, value: Any, *, signal_id: str) -> int:
        schema = type(value)
        return await self._apply(
            "signal",
            run_id,
            id=signal_id,
            schema=schema_id(schema),
            value=typed(schema, value),
        )

    async def cancel(self, run_id: str, *, timeout: float | None = None) -> bool:
        async with asyncio.timeout(timeout):
            return await self._apply("cancel", run_id)

    async def resume(
        self, run_id: str, *, step: str, revision: int, reason: str, decision: str
    ) -> bool:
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
        self.check("rerun", run_id)
        if failed_only:
            async with self.engine.connect() as conn:
                rows = await conn.execute(
                    text("""select y.run_id from queuecumber.children c join queuecumber.runs y on c.child=y.run_id
                 where c.parent=:run and y.namespace=:ns and y.tenant=:tenant and y.status in ('FAILED','TIMED_OUT')"""),
                    dict(run=run_id, ns=self.namespace, tenant=self.tenant),
                )
                for row in rows:
                    self.check("rerun", str(row[0]))
        target = await self._apply(
            "rerun", run_id, key=idempotency_key, reason=reason, failed_only=failed_only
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
        if (
            not isinstance(workflow, Handler)
            or workflow.kind != "workflow"
            or self.app.handlers.get(workflow.name) is not workflow
        ):
            raise TypeError("registered workflow required")
        self.check("start", workflow.name)
        data = encode(typed(workflow.input, request))
        if len(data) > 4 << 20:
            raise ValueError("input too large")
        run = str(uuid4())
        j: dict[str, Any] = dict(
            namespace=self.namespace,
            tenant=self.tenant,
            workflow=workflow.name,
            registration=workflow.registration,
            key=idempotency_key or run,
            run=run,
            input=json.loads(data),
            workflow_id=workflow_id,
        )
        if workflow.deduplication_key:
            key = workflow.deduplication_key(request)
            if key is not None:
                j["dedup"] = json.loads(encode(key))
        if request_ttl is not None:
            j["ttl_ms"] = round(request_ttl * 1000)
        return j

    async def start(
        self,
        workflow: Handler[InputT, T],
        request: InputT,
        *,
        workflow_id: str | None = None,
        idempotency_key: str | None = None,
        session: AsyncSession | None = None,
        request_ttl: float | None = None,
    ) -> RunHandle[T]:
        j = self.start_request(
            workflow,
            request,
            workflow_id=workflow_id,
            idempotency_key=idempotency_key,
            request_ttl=request_ttl,
        )
        stmt = text("select queuecumber.apply('start',cast(:request as jsonb))")
        args = {"request": json.dumps(j)}
        if session is None:
            async with self.engine.begin() as conn:
                run = (await conn.execute(stmt, args)).scalar_one()
        else:
            run = (await session.execute(stmt, args)).scalar_one()
        return RunHandle(self, run, workflow.output)
