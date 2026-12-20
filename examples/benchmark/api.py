# SPDX-FileCopyrightText: Queuecumber contributors

"""One FastAPI server. All three endpoints wait for the real result."""

import os
from contextlib import asynccontextmanager
from pathlib import Path
from typing import TYPE_CHECKING, Literal

from fastapi import FastAPI, Request
from prefect.client.orchestration import get_client
from prefect.deployments.flow_runs import arun_deployment
from prefect.types.entrypoint import EntrypointType
from pydantic import BaseModel, Field

from examples.application import client
from examples.from_prefect.after import shipment_flow as workflow
from examples.from_prefect.before import shipment_flow as flow
from examples.from_prefect.job import Receipt, Shipment, quote
from examples.settings import BenchmarkSettings

if TYPE_CHECKING:
    from collections.abc import AsyncIterator


class Payload(BaseModel):
    """Validate the benchmark request body."""

    order_id: str = Field(min_length=1, max_length=64)
    delay_ms: int = Field(ge=0, le=5000)


@asynccontextmanager
async def lifespan(api: FastAPI) -> AsyncIterator[None]:
    """Open shared resources once per API process."""
    deployment = await flow.ato_deployment(
        name="process",
        work_pool_name="quotes",
        entrypoint_type=EntrypointType.MODULE_PATH,
        job_variables={"working_dir": str(Path.cwd())},
    )
    api.state.deployment = await deployment.aapply()
    async with client() as sdk, get_client() as prefect:
        api.state.prefect = prefect
        api.state.sdk = sdk
        yield


api = FastAPI(lifespan=lifespan)


@api.post("/run/{engine}")
async def run(
    engine: Literal["direct", "prefect", "queuecumber"],
    payload: Payload,
    request: Request,
) -> Receipt:
    """Return the same shipment quote through the requested execution engine."""
    job = Shipment(payload.order_id, payload.delay_ms)
    if engine == "direct":
        return await quote(job)
    if engine == "prefect":
        state = request.app.state
        run = await arun_deployment(
            state.deployment,
            client=state.prefect,
            parameters={"shipment": payload.model_dump()},
            idempotency_key=payload.order_id,
            timeout=60,
            poll_interval=0.05,
            as_subflow=False,
        )
        if not run.state or not run.state.is_final():
            raise TimeoutError(str(run.id))
        receipt = await run.state.aresult()
        if receipt.pid in (os.getpid(), BenchmarkSettings().worker_pid):
            msg = "Expected a Prefect flow subprocess"
            raise RuntimeError(msg)
        return receipt
    handle = await request.app.state.sdk.start(
        workflow,
        job,
        idempotency_key=payload.order_id,
    )
    return await handle.result(timeout=60)
