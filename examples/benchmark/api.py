# SPDX-FileCopyrightText: Queuecumber contributors

"""One FastAPI server. Every endpoint waits for the real result.

prefect_warm is a decomposition route, not a product path: it runs the same
Prefect flow/task in the API process, isolating engine overhead from the
subprocess cold start that prefect (Process worker) pays on every flow.
"""

import asyncio
import os
from contextlib import asynccontextmanager
from pathlib import Path
from typing import TYPE_CHECKING, Literal

from fastapi import FastAPI, Request, Response
from prefect.client.orchestration import get_client
from prefect.deployments.flow_runs import arun_deployment
from prefect.types.entrypoint import EntrypointType
from pydantic import BaseModel, Field
from temporalio.client import Client

from examples.application import client
from examples.benchmark.temporal_ship import (
    TASK_QUEUE,
    ShipmentWorkflow,
)
from examples.benchmark.temporal_ship import (
    Receipt as TemporalReceipt,
)
from examples.benchmark.temporal_ship import (
    Shipment as TemporalShipment,
)
from examples.from_prefect.after import shipment_flow as workflow
from examples.from_prefect.before import shipment_flow as flow
from examples.from_prefect.job import Receipt, Shipment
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
        temporal_address = BenchmarkSettings().temporal_address
        if temporal_address:
            api.state.temporal = await Client.connect(
                temporal_address,
                namespace="default",
            )
        yield


api = FastAPI(lifespan=lifespan)


@api.post("/run/{engine}")
async def run(
    engine: Literal["prefect_warm", "prefect", "queuecumber", "temporal"],
    payload: Payload,
    request: Request,
    response: Response,
) -> Receipt:
    """Return the same shipment quote through the requested execution engine."""
    job = Shipment(payload.order_id, payload.delay_ms)
    if engine == "prefect_warm":
        return await flow(job)
    if engine == "temporal":
        state = request.app.state
        handle = await state.temporal.start_workflow(
            ShipmentWorkflow.run,
            TemporalShipment(payload.order_id, payload.delay_ms),
            id=payload.order_id,
            task_queue=TASK_QUEUE,
        )
        received: TemporalReceipt = await asyncio.wait_for(handle.result(), timeout=60)
        receipt = Receipt(
            received.label,
            received.started_ns,
            received.finished_ns,
            received.pid,
        )
        temporal_worker_pid = BenchmarkSettings().temporal_worker_pid
        if receipt.pid == os.getpid() or (
            temporal_worker_pid and receipt.pid != temporal_worker_pid
        ):
            msg = "Expected a Temporal activity in the worker process"
            raise RuntimeError(msg)
        return receipt
    if engine == "prefect":
        state = request.app.state
        run_state = await arun_deployment(
            state.deployment,
            client=state.prefect,
            parameters={"shipment": payload.model_dump()},
            idempotency_key=payload.order_id,
            timeout=60,
            poll_interval=0.05,
            as_subflow=False,
        )
        if not run_state.state or not run_state.state.is_final():
            raise TimeoutError(str(run_state.id))
        receipt = await run_state.state.aresult()
        if receipt.pid in (os.getpid(), BenchmarkSettings().worker_pid):
            msg = "Expected a Prefect flow subprocess"
            raise RuntimeError(msg)
        return receipt
    handle = await request.app.state.sdk.start(
        workflow,
        job,
        idempotency_key=payload.order_id,
    )
    modes: set[str] = set()
    handle._wait_modes = modes  # noqa: SLF001
    receipt = await handle.result(timeout=60)
    response.headers["X-Queuecumber-Wait"] = ", ".join(sorted(modes)) or "immediate"
    return receipt
