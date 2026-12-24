# SPDX-FileCopyrightText: Queuecumber contributors

"""Optional business-addressed workflow operations."""

from typing import Any, Protocol, runtime_checkable


class ActiveRunNotFound(LookupError):  # noqa: N818 - SDK routing contract.
    """No open run can receive this signal."""


class AmbiguousActiveRun(LookupError):  # noqa: N818 - SDK routing contract.
    """Several open runs share this business address."""


class RunChanged(RuntimeError):  # noqa: N818 - SDK routing contract.
    """The recipient differs from the guarded or authorized run."""


class RunNotSignalable(RuntimeError):  # noqa: N818 - SDK routing contract.
    """The run cannot accept a new signal in its current state."""


class SignalConflict(ValueError):  # noqa: N818 - SDK routing contract.
    """The signal ID was already used with a different schema or value."""


@runtime_checkable
class WorkflowRouting(Protocol):
    """Resolve business addresses and deliver signals atomically."""

    async def workflow_targets(self, request: dict[str, Any]) -> list[tuple[str, str]]:
        """Return the original recipient for a retry or up to two open runs."""

    async def route_signal(self, request: dict[str, Any]) -> int:
        """Revalidate scope and guards, deduplicate and persist in one transaction."""
