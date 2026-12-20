# SPDX-FileCopyrightText: Queuecumber contributors

"""Storage contract for the asynchronous workflow client."""

from abc import ABC, abstractmethod
from dataclasses import dataclass
from typing import Any


@dataclass(frozen=True, slots=True)
class RunKey:
    """Identify a run within its namespace and tenant."""

    namespace: str
    tenant: str
    run_id: str


class Backend(ABC):
    """Implement atomic commands and scoped reads for a Client."""

    @abstractmethod
    async def execute(
        self,
        operation: str,
        request: dict[str, Any],
        *,
        session: object | None = None,
    ) -> Any:  # noqa: ANN401 - Each command defines its own response type.
        """Apply one command. Join a supplied transaction or reject it explicitly."""

    @abstractmethod
    async def workflow(self, key: RunKey) -> str:
        """Return the registered workflow name for this run."""

    @abstractmethod
    async def result(self, key: RunKey) -> tuple[str, Any]:
        """Return the current status and the serialized workflow result."""

    @abstractmethod
    async def child_summary(self, key: RunKey) -> dict[str, int]:
        """Count child runs by status."""

    @abstractmethod
    async def failed_children(self, key: RunKey) -> list[str]:
        """List failed and timed-out child IDs for rerun authorization."""
