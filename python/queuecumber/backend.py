# SPDX-FileCopyrightText: Queuecumber contributors

"""Storage contract for the asynchronous workflow client."""

from dataclasses import dataclass
from typing import Any, Literal, Protocol

type ClientCommand = Literal[
    "start",
    "start_many",
    "signal",
    "cancel",
    "resume",
    "rerun",
    "schedule",
    "pause_schedule",
]


@dataclass(frozen=True, slots=True)
class RunKey:
    """Identify a run within its namespace and tenant."""

    namespace: str
    tenant: str
    run_id: str


class Backend(Protocol):
    """Support scoped reads and atomic commands without importing a driver."""

    async def execute(
        self,
        operation: ClientCommand,
        request: dict[str, Any],
        *,
        session: object | None = None,
    ) -> Any:  # noqa: ANN401 - Each command defines its own response type.
        """Apply one command. Join a supplied transaction or reject it explicitly."""

    async def workflow(self, key: RunKey) -> str:
        """Return the registered workflow name for this run."""

    async def result(self, key: RunKey) -> tuple[str, Any]:
        """Return the current status and the serialized workflow result."""

    async def child_summary(self, key: RunKey) -> dict[str, int]:
        """Count child runs by status."""

    async def failed_children(self, key: RunKey) -> list[str]:
        """List failed and timed-out child IDs for rerun authorization."""
