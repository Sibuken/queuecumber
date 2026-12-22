# SPDX-FileCopyrightText: Queuecumber contributors

"""Acknowledge orders after the business commit and the orchestrator's submission."""

import os
from contextlib import asynccontextmanager, nullcontext
from dataclasses import asdict
from pathlib import Path
from typing import TYPE_CHECKING, Literal

from fastapi import FastAPI, HTTPException, Request
from prefect.client.orchestration import get_client
from prefect.deployments.flow_runs import arun_deployment
from prefect.types.entrypoint import EntrypointType
from pydantic import BaseModel, Field
from sqlalchemy import text

from examples.application import client
from examples.benchmark.orders.deployment import order_flow
from examples.benchmark.orders.jobs import ShipmentBatch
from examples.benchmark.orders.workflow import fulfill
from examples.fastapi_sqlalchemy.storage import business_engine
from examples.settings import OrderBenchmarkSettings

if TYPE_CHECKING:
    from collections.abc import AsyncGenerator


class Order(BaseModel):
    """Validate an incoming order before submitting work."""

    id: str = Field(pattern=r"^[a-f0-9]{32}$")
    units: int = Field(ge=1, le=100)


class Payload(BaseModel):
    """Validate the benchmark request body."""

    orders: list[Order] = Field(min_length=1, max_length=20)
    delay_ms: int = Field(ge=0, le=5000)


@asynccontextmanager
async def lifespan(api: FastAPI) -> AsyncGenerator[None]:
    """Open shared resources once per API process."""
    settings = OrderBenchmarkSettings()
    if settings.procrastinate_only:
        from examples.benchmark.orders import queued  # noqa: PLC0415

        api.state.orders = business_engine()
        api.state.prefect = None
        api.state.sdk = None
        api.state.queued = queued.fulfill
        try:
            async with queued.app.open_async():
                yield
        finally:
            await api.state.orders.dispose()
        return
    only = settings.queuecumber_only
    if not only:
        deployment = await order_flow.ato_deployment(
            name="process",
            work_pool_name="quotes",
            entrypoint_type=EntrypointType.MODULE_PATH,
            job_variables={"working_dir": str(Path.cwd())},
        )
        api.state.deployment = await deployment.aapply()
    api.state.orders = business_engine()
    try:
        context = nullcontext() if only else get_client()
        async with client() as sdk, context as prefect:
            api.state.sdk = sdk
            api.state.prefect = prefect
            yield
    finally:
        await api.state.orders.dispose()


api = FastAPI(lifespan=lifespan)


@api.post("/orders/{engine}", status_code=202)
async def accept(
    engine: Literal["prefect", "queuecumber", "procrastinate"],
    payload: Payload,
    request: Request,
) -> dict[str, str | int]:
    """Start a batch and return its run ID and API process ID."""
    state = request.app.state
    if engine == "prefect" and state.prefect is None:
        raise HTTPException(status_code=404, detail="Prefect disabled")
    if engine == "procrastinate" and not hasattr(state, "queued"):
        raise HTTPException(status_code=404, detail="Procrastinate disabled")
    if engine == "queuecumber" and state.sdk is None:
        raise HTTPException(status_code=404, detail="Queuecumber disabled")
    batch = ShipmentBatch([order.id for order in payload.orders], payload.delay_ms)
    async with state.orders.begin() as conn:
        await conn.execute(
            text("insert into load_orders(id,units) values (:id,:units)"),
            [order.model_dump() for order in payload.orders],
        )
    if engine == "prefect":
        run = await arun_deployment(
            state.deployment,
            client=state.prefect,
            parameters={"batch": asdict(batch)},
            idempotency_key=batch.ids[0],
            timeout=0,
            as_subflow=False,
        )
        run_id = str(run.id)
    elif engine == "procrastinate":
        run_id = str(await state.queued.defer_async(**asdict(batch)))
    else:
        handle = await state.sdk.start(fulfill, batch, idempotency_key=batch.ids[0])
        run_id = handle.run_id
    return {"run_id": run_id, "api_pid": os.getpid()}
