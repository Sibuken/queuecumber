"""Prepare a cutting proposal from live demand without reserving inventory."""

from examples.application import app
from examples.workloads.cpu_bound import optimize
from examples.workloads.io_bound import read_stock
from queuecumber import WorkflowContext


@app.workflow(name="mill.propose.v1")
async def propose(ctx: WorkflowContext, grade: str) -> list[int]:
    lengths = await read_stock(grade)
    return await optimize(lengths)
