# SPDX-FileCopyrightText: Queuecumber contributors

"""The SDK can use a backend without opening any PostgreSQL connections."""

from contextlib import asynccontextmanager
from typing import TYPE_CHECKING, get_args
from unittest.mock import Mock

import pytest

from queuecumber import App, Client, WorkflowContext
from queuecumber.backend import Backend, ClientCommand, RunKey
from queuecumber.postgres import Postgres

if TYPE_CHECKING:
    from collections.abc import AsyncGenerator, Awaitable, Callable

app = App("cloud")


@app.workflow(name="backend.label.v1")
async def label(_ctx: WorkflowContext, order: str) -> str:
    """Produce a label for the client test."""
    return order


class RecordingBackend:
    """Record client operations without contacting PostgreSQL."""

    def __init__(self) -> None:
        """Start with empty command and read histories."""
        self.commands = []
        self.reads = []

    async def execute(
        self,
        operation: str,
        request: dict,
        *,
        session: object | None = None,
    ) -> object:
        """Record a backend command and its transaction."""
        self.commands.append((operation, request, session))
        return {"start": "one", "rerun": "two", "signal": 1}.get(operation, True)

    async def workflow(self, key: RunKey) -> str:
        """Return the workflow registered for the run."""
        self.reads.append(key)
        return label.name

    async def result(self, key: RunKey) -> tuple:
        """Read the stored result for a run."""
        self.reads.append(key)
        return "SUCCEEDED", "BOX-17"

    async def child_summary(self, key: RunKey) -> dict:
        """Return child counts grouped by state."""
        self.reads.append(key)
        return {"FAILED": 1}

    async def failed_children(self, key: RunKey) -> list[str]:
        """List children eligible for rerun."""
        self.reads.append(key)
        return ["failed"]


def test_backend_choice() -> None:
    engine = Mock()
    assert Client(app, "cloud", "shop", engine).engine is engine
    backend: Backend = Postgres(engine)
    explicit = Client(app, "cloud", "shop", backend=backend)
    assert explicit.engine is engine
    with pytest.raises(TypeError):
        Client(app, "cloud", "shop")
    with pytest.raises(TypeError):
        Client(app, "cloud", "shop", object(), backend=RecordingBackend())


async def test_backend_dispatch_and_scope() -> None:
    backend = RecordingBackend()
    client = Client(app, "cloud", "shop", backend=backend)
    handle = await client.start(label, "BOX-17", idempotency_key="order")
    assert await handle.status() == "SUCCEEDED"
    assert await handle.result() == "BOX-17"
    assert await client.summary(handle.run_id) == {"FAILED": 1}
    await client.signal("one", "ok", signal_id="event")
    await client.cancel("one")
    await client.resume("one", step="s1", revision=2, reason="repair", decision="d")
    await client.schedule("daily", label, "BOX-17", interval=60)
    await client.pause_schedule("daily")
    other = await client.rerun(
        "one",
        idempotency_key="retry",
        reason="retry",
        failed_only=True,
    )
    assert other.run_id == "two"
    assert backend.reads[-1] == RunKey("cloud", "shop", "two")
    assert set(backend.reads[:-1]) == {RunKey("cloud", "shop", "one")}
    assert [op for op, _, _ in backend.commands] == [
        "start",
        "signal",
        "cancel",
        "resume",
        "schedule",
        "pause_schedule",
        "rerun",
    ]
    assert {op for op, _, _ in backend.commands} == set(
        get_args(ClientCommand.__value__),
    )
    for _, request, session in backend.commands:
        assert (request["namespace"], request["tenant"]) == ("cloud", "shop")
        assert session is None


async def test_denied_child_blocks_rerun() -> None:
    backend = RecordingBackend()
    client = Client(
        app,
        "cloud",
        "shop",
        backend=backend,
        authorize=lambda _ns, _tenant, _action, target: target != "failed",
    )
    with pytest.raises(PermissionError):
        await client.rerun(
            "one",
            idempotency_key="retry",
            reason="repair",
            failed_only=True,
        )
    assert not backend.commands


async def test_adaptive_polling_and_authorization() -> None:
    states = iter([("RUNNING", None), ("RUNNING", None), ("SUCCEEDED", "BOX-18")])
    checks: list[tuple[str, str]] = []
    poller_entries = 0

    class FastBackend(RecordingBackend):
        @asynccontextmanager
        async def result_poller(
            self,
        ) -> AsyncGenerator[Callable[[RunKey], Awaitable[tuple[str, object]]]]:
            nonlocal poller_entries
            poller_entries += 1

            async def read(key: RunKey) -> tuple[str, object]:
                self.reads.append(key)
                return next(states)

            yield read

    backend = FastBackend()
    client = Client(
        app,
        "cloud",
        "shop",
        backend=backend,
        authorize=lambda _ns, _tenant, action, target: (
            checks.append((action, target)) is None
        ),
    )
    handle = await client.start(label, "BOX-18", idempotency_key="fast")
    assert await handle.result(timeout=1) == "BOX-18"
    assert poller_entries == 1
    assert len(backend.reads) == 3
    assert checks == [
        ("start", label.name),
        ("read", handle.run_id),
        ("read", handle.run_id),
        ("read", handle.run_id),
    ]

    plain_states = iter([("RUNNING", None), ("SUCCEEDED", "BOX-19")])

    class PlainBackend(RecordingBackend):
        async def result(self, key: RunKey) -> tuple:
            self.reads.append(key)
            return next(plain_states)

    plain_client = Client(app, "cloud", "shop", backend=PlainBackend())
    plain_handle = await plain_client.start(label, "BOX-19", idempotency_key="plain")
    assert await plain_handle.result(timeout=1) == "BOX-19"
