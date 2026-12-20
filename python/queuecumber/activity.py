"""Activity lifecycle, retry policy and outcomes."""

from __future__ import annotations

import asyncio
import math
from collections.abc import AsyncGenerator, Awaitable, Callable
from contextlib import asynccontextmanager, contextmanager
from dataclasses import dataclass
from typing import (
    Generic,
    TypeVar,
)

T = TypeVar("T")
InputT = TypeVar("InputT")


class ActivityError(Exception):
    def __init__(self, code: str):
        self.code = code
        super().__init__(code)


class WorkflowFailed(Exception):
    pass


class UnknownEffect(Exception):
    pass


class TemporaryFailure(Exception):
    pass


class EffectAbsent(Exception):
    pass


@dataclass(frozen=True)
class RetryPolicy:
    max_attempts: int = 1
    initial_delay_ms: int = 500
    multiplier: float = 2
    max_delay_ms: int = 5000
    jitter: str = "none"

    def __post_init__(self) -> None:
        if (
            not all(
                type(v) is int and 0 < v < 2**31
                for v in (self.max_attempts, self.initial_delay_ms, self.max_delay_ms)
            )
            or not math.isfinite(self.multiplier)
            or self.multiplier < 1
            or self.jitter not in ("full", "none")
        ):
            raise ValueError("invalid retry policy")


@dataclass(frozen=True)
class ActivityContext(Generic[T]):
    resources: T
    run_id: str
    step_id: str
    attempt_id: str
    effect_id: str
    deadline: int
    _cancel: asyncio.Event | None = None

    @property
    def cancel_requested(self) -> bool:
        return self._cancel is not None and self._cancel.is_set()

    _progress: Callable[[], None] | None = None

    _permit: Callable[..., Awaitable[None]] | None = None
    _loop: asyncio.AbstractEventLoop | None = None

    @asynccontextmanager
    async def rate_limit(self, policy: str, *, key: str) -> AsyncGenerator[None]:
        if self._permit is None:
            raise RuntimeError("no permit channel")
        await self._permit(policy, key)
        yield

    @contextmanager
    def rate_limit_sync(self, policy: str, *, key: str):
        if self._permit is None or self._loop is None:
            raise RuntimeError("no permit channel")
        try:
            current = asyncio.get_running_loop()
        except RuntimeError:
            current = None
        if current is self._loop:
            raise RuntimeError("use async rate_limit")

        async def acquire() -> None:
            assert self._permit is not None
            await self._permit(policy, key)

        asyncio.run_coroutine_threadsafe(acquire(), self._loop).result()
        yield

    def heartbeat_sync(self) -> None:
        if self._progress:
            self._progress()

    async def heartbeat(self) -> None:
        self.heartbeat_sync()
        await asyncio.sleep(0)
