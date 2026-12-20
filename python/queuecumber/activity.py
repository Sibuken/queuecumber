# SPDX-FileCopyrightText: Queuecumber contributors

"""Activity lifecycle, retry policy and outcomes."""

from __future__ import annotations

import asyncio
import math
from contextlib import asynccontextmanager, contextmanager
from dataclasses import dataclass
from typing import (
    TYPE_CHECKING,
    TypeVar,
)

if TYPE_CHECKING:
    from collections.abc import AsyncGenerator, Awaitable, Callable, Generator

T = TypeVar("T")
InputT = TypeVar("InputT")


class ActivityError(Exception):
    """Report a known failure using a stable application code."""

    def __init__(self, code: str) -> None:
        """Expose the application code to the workflow."""
        self.code = code
        super().__init__(code)


class WorkflowFailed(Exception):  # noqa: N818 - Keep the published exception name.
    """Report a terminal run state and its recorded failure."""


class UnknownEffect(Exception):  # noqa: N818 - Keep the published exception name.
    """Indicate that the provider may already have applied the operation."""


class TemporaryFailure(Exception):  # noqa: N818 - Keep the published exception name.
    """Request another attempt within the configured retry budget."""


class EffectAbsent(Exception):  # noqa: N818 - Keep the published exception name.
    """Confirm during reconciliation that the original effect is absent."""


@dataclass(frozen=True)
class RetryPolicy:
    """Bound attempts and exponential backoff in milliseconds."""

    max_attempts: int = 1
    initial_delay_ms: int = 500
    multiplier: float = 2
    max_delay_ms: int = 5000
    jitter: str = "none"

    def __post_init__(self) -> None:
        """Reject invalid budgets before registering the handler."""
        if (
            not all(
                type(v) is int and 0 < v < 2**31
                for v in (self.max_attempts, self.initial_delay_ms, self.max_delay_ms)
            )
            or not math.isfinite(self.multiplier)
            or self.multiplier < 1
            or self.jitter not in ("full", "none")
        ):
            msg = "invalid retry policy"
            raise ValueError(msg)


@dataclass(frozen=True)
class ActivityContext[T]:
    """Expose resources and attempt metadata to an activity."""

    resources: T
    run_id: str
    step_id: str
    attempt_id: str
    effect_id: str
    deadline: int
    _cancel: asyncio.Event | None = None

    @property
    def cancel_requested(self) -> bool:
        """Return whether the worker requested cancellation."""
        return self._cancel is not None and self._cancel.is_set()

    _progress: Callable[[], None] | None = None

    _permit: Callable[..., Awaitable[None]] | None = None
    _loop: asyncio.AbstractEventLoop | None = None

    @asynccontextmanager
    async def rate_limit(self, policy: str, *, key: str) -> AsyncGenerator[None]:
        """Acquire a permit before entering an asynchronous operation."""
        if self._permit is None:
            msg = "no permit channel"
            raise RuntimeError(msg)
        await self._permit(policy, key)
        yield

    @contextmanager
    def rate_limit_sync(self, policy: str, *, key: str) -> Generator[None]:
        """Acquire a permit from a synchronous executor thread."""
        permit = self._permit
        if permit is None or self._loop is None:
            msg = "no permit channel"
            raise RuntimeError(msg)
        try:
            current = asyncio.get_running_loop()
        except RuntimeError:
            current = None
        if current is self._loop:
            msg = "use async rate_limit"
            raise RuntimeError(msg)

        async def acquire() -> None:
            await permit(policy, key)

        asyncio.run_coroutine_threadsafe(acquire(), self._loop).result()
        yield

    def heartbeat_sync(self) -> None:
        """Report progress from a blocking activity."""
        if self._progress:
            self._progress()

    async def heartbeat(self) -> None:
        """Report progress from an asynchronous activity."""
        self.heartbeat_sync()
        await asyncio.sleep(0)
