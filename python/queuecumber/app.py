"""Application registry, decorators and resource lifetimes."""

from __future__ import annotations

import math
import warnings
from collections.abc import AsyncGenerator, Awaitable, Callable
from contextlib import AsyncExitStack, asynccontextmanager
from dataclasses import asdict
from typing import (
    Any,
    Protocol,
    overload,
)

from .activity import ActivityContext, InputT, RetryPolicy, T
from .scheduling import route, schedule_definition, selector
from .workflow import Handler, deterministic


class ActivityDecorator(Protocol):
    @overload
    def __call__(
        self, fn: Callable[[ActivityContext[Any], InputT], Awaitable[T]], /
    ) -> Handler[InputT, T]: ...
    @overload
    def __call__(
        self, fn: Callable[[InputT], Awaitable[T]], /
    ) -> Handler[InputT, T]: ...

    @overload
    def __call__(
        self, fn: Callable[[ActivityContext[Any], InputT], T], /
    ) -> Handler[InputT, T]: ...
    @overload
    def __call__(self, fn: Callable[[InputT], T], /) -> Handler[InputT, T]: ...


class App:
    def __init__(self, name: str):
        self.name = name
        self.rates: dict[str, dict] = {}
        self.schedules: dict[str, dict] = {}
        self.manual_starts: dict[str, Callable] = {}
        self.handlers: dict[str, Handler] = {}
        self.hooks: dict[str, list[Any]] = {}

    def rate_policy(self, name: str, *, rate: float, burst: int = 1) -> None:
        if (
            not name
            or name in self.rates
            or not math.isfinite(rate)
            or rate <= 0
            or type(burst) is not int
            or burst < 1
        ):
            raise ValueError("rate policy")
        self.rates[name] = dict(rate=rate, burst=burst)

    def schedule(
        self,
        name: str,
        handler: Handler,
        value: Any,
        *,
        tenant: str = "default",
        **options: Any,
    ) -> None:
        if name in self.schedules or self.handlers.get(handler.name) is not handler:
            raise ValueError("schedule handler")
        self.schedules[name] = schedule_definition(
            name, handler, value, tenant=tenant, **options
        )

    def lifespan(self, *, pool: str) -> Callable:
        def register(fn: Callable) -> Callable:
            if pool not in ("async_io", "blocking_io", "isolated"):
                raise ValueError(pool)
            self.hooks.setdefault(pool, []).append(asynccontextmanager(fn))
            return fn

        return register

    @asynccontextmanager
    async def resources(self, pool: str) -> AsyncGenerator[Any]:
        async with AsyncExitStack() as stack:
            values = [
                await stack.enter_async_context(fn()) for fn in self.hooks.get(pool, [])
            ]
            yield tuple(values) if len(values) > 1 else next(iter(values), None)

    def _register(
        self, fn: Callable, kind: str, name: str | None, **policy: Any
    ) -> Handler:
        if not name:
            name = f"{fn.__module__}.{fn.__qualname__}"
            warnings.warn("implicit handler name changes when moved", stacklevel=2)
        if name in self.handlers:
            raise ValueError(name)
        h = Handler(fn, kind, name, policy)
        self.handlers[name] = h
        return h

    def workflow(
        self,
        fn: Callable | None = None,
        *,
        name: str | None = None,
        queue: str = "default",
        version: str = "1",
        priority: str = "normal",
        fairness_key: Callable | None = None,
        concurrency_key: Callable | None = None,
        concurrency_limit: int | None = None,
        limit_name: str | None = None,
        lock_key: Callable | None = None,
        lock_mode: str = "REJECT",
        signals: tuple[type, ...] = (),
        deduplication_key: Callable | None = None,
        queue_timeout: float | None = None,
        workflow_timeout: float | None = None,
    ) -> Any:
        def register(f: Callable) -> Handler:
            deterministic(f)
            budgets = route(queue, version, priority, fairness_key)
            if concurrency_key is not None or concurrency_limit is not None:
                if (
                    concurrency_key is None
                    or type(concurrency_limit) is not int
                    or concurrency_limit < 1
                ):
                    raise ValueError("concurrency")
                budgets.update(
                    concurrency_key=selector(concurrency_key),
                    concurrency_limit=concurrency_limit,
                    limit_name=limit_name or name or f.__qualname__,
                )
            if lock_mode not in ("REJECT", "WAIT"):
                raise ValueError("lock_mode")
            if lock_key:
                budgets.update(lock_key=selector(lock_key), lock_mode=lock_mode)
            for key, seconds in (
                ("queue_ms", queue_timeout),
                ("workflow_ms", workflow_timeout),
            ):
                if seconds is not None:
                    if not 0 < round(seconds * 1000) < 2**53:
                        raise ValueError("timeout")
                    budgets[key] = round(seconds * 1000)
            return self._register(
                f,
                "workflow",
                name,
                signals=signals,
                deduplication_key=deduplication_key,
                **budgets,
            )

        return register(fn) if fn else register

    @overload
    def activity(
        self, fn: Callable[[ActivityContext[Any], InputT], Awaitable[T]], /
    ) -> Handler[InputT, T]: ...
    @overload
    def activity(
        self, fn: Callable[[InputT], Awaitable[T]], /
    ) -> Handler[InputT, T]: ...
    @overload
    def activity(self, fn: Callable[[InputT], T], /) -> Handler[InputT, T]: ...
    @overload
    def activity(
        self,
        fn: None = None,
        *,
        name: str | None = None,
        queue: str = "default",
        version: str = "1",
        priority: str = "normal",
        fairness_key: Callable | None = None,
        rate_policy: str | None = None,
        rate_key: Callable | None = None,
        pool: str | None = None,
        idempotent: bool = False,
        retry: RetryPolicy = RetryPolicy(),
        reconcile: Callable | None = None,
        attempt_timeout: float | None = None,
        heartbeat_timeout: float | None = None,
    ) -> ActivityDecorator: ...

    def activity(
        self,
        fn: Callable | None = None,
        *,
        name: str | None = None,
        queue: str = "default",
        version: str = "1",
        priority: str = "normal",
        fairness_key: Callable | None = None,
        rate_policy: str | None = None,
        rate_key: Callable | None = None,
        pool: str | None = None,
        idempotent: bool = False,
        retry: RetryPolicy = RetryPolicy(),
        reconcile: Callable | None = None,
        attempt_timeout: float | None = None,
        heartbeat_timeout: float | None = None,
    ) -> Any:
        def register(f: Callable) -> Handler:
            limits = route(queue, version, priority, fairness_key)
            if rate_policy is not None or rate_key is not None:
                if rate_policy not in self.rates or not rate_key:
                    raise ValueError("rate policy")
                limits.update(rate_policy=rate_policy, rate_key=selector(rate_key))
            for key, seconds in (
                ("attempt_ms", attempt_timeout),
                ("heartbeat_ms", heartbeat_timeout),
            ):
                if seconds is not None:
                    if not 0 < round(seconds * 1000) < 2**53:
                        raise ValueError("timeout")
                    limits[key] = round(seconds * 1000)
            check = None
            if reconcile:
                check = self._register(
                    reconcile, "reconcile", (name or f.__qualname__) + ".check"
                ).name
            return self._register(
                f,
                "activity",
                name,
                pool=pool,
                idempotent=idempotent,
                retry=asdict(retry),
                reconcile=check,
                **limits,
            )

        return register(fn) if fn else register
