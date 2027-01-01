# SPDX-FileCopyrightText: Queuecumber contributors

"""QC-01 application with historical commands and a durable refusal."""

from dataclasses import dataclass

from queuecumber import App, WorkflowContext

app = App("cloud")


@dataclass
class Command:
    """Identify the node and quota reservation."""

    node: str
    batch: str


@app.workflow(name="vm.v1")
async def first(_ctx: WorkflowContext, item: Command) -> Command:
    """Return a typed receipt."""
    return item


@app.workflow(name="vm.v2", deduplication_key=lambda item: item.node)
async def second(_ctx: WorkflowContext, item: Command) -> Command:
    """Return a typed receipt."""
    return item


@app.workflow(name="quota")
async def reserve(_ctx: WorkflowContext, item: Command) -> None:
    """Record a successful null result."""


@app.workflow(name="refused")
async def compensate(_ctx: WorkflowContext, _item: Command) -> str:
    """Exercise a failed run after a durable refusal."""
    msg = "refused"
    raise ValueError(msg)
