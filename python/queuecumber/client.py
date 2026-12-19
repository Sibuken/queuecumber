from __future__ import annotations
import asyncio
import json
from typing import Generic
from uuid import uuid4
from sqlalchemy import text
from sqlalchemy.ext.asyncio import AsyncEngine, AsyncSession
from . import App, Handler, WorkflowFailed, InputT, T, encode, typed


class RunHandle(Generic[T]):
    def __init__(self, client: Client, run_id: str, output: type):
        self.client = client
        self.run_id = run_id
        self.output = output

    async def _read(self):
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
    def __init__(self, app: App, namespace: str, tenant_id: str, engine: AsyncEngine):
        self.app = app
        self.namespace = namespace
        self.tenant = tenant_id
        self.engine = engine

    async def start(
        self,
        workflow: Handler[InputT, T],
        request: InputT,
        *,
        workflow_id: str | None = None,
        idempotency_key: str | None = None,
        session: AsyncSession | None = None,
    ) -> RunHandle[T]:
        if (
            not isinstance(workflow, Handler)
            or workflow.kind != "workflow"
            or self.app.handlers.get(workflow.name) is not workflow
        ):
            raise TypeError("registered workflow required")
        data = encode(typed(workflow.input, request))
        if len(data) > 4 << 20:
            raise ValueError("input too large")
        run = str(uuid4())
        j = dict(
            namespace=self.namespace,
            tenant=self.tenant,
            workflow=workflow.name,
            registration=workflow.registration,
            key=idempotency_key or run,
            run=run,
            input=json.loads(data),
            workflow_id=workflow_id,
        )
        stmt = text("select queuecumber.apply('start',cast(:request as jsonb))")
        args = {"request": json.dumps(j)}
        if session is None:
            async with self.engine.begin() as conn:
                run = (await conn.execute(stmt, args)).scalar_one()
        else:
            run = (await session.execute(stmt, args)).scalar_one()
        return RunHandle(self, run, workflow.output)
