# SPDX-FileCopyrightText: Queuecumber contributors

"""Application registry, decorators and resource lifetimes."""

from __future__ import annotations

import inspect
import math
import warnings
from contextlib import AsyncExitStack, asynccontextmanager
from dataclasses import asdict
from typing import (
    TYPE_CHECKING,
    Any,
    Protocol,
    Unpack,
    overload,
)

from .activity import ActivityContext, InputT, RetryPolicy, T
from .scheduling import ScheduleOptions, route, schedule_definition, selector
from .workflow import Handler, deterministic

if TYPE_CHECKING:
    from collections.abc import AsyncGenerator, Awaitable, Callable

    from .subscriptions import (
        Credentials,
        InvalidPolicy,
        RabbitMQ,
        SecretRequest,
        Subscription,
        UnmatchedPolicy,
    )

    type Provider = Callable[[SecretRequest], Awaitable[Credentials]]

DEFAULT_RETRY = RetryPolicy()


class ActivityDecorator(Protocol):
    """Preserve the input and result types of a decorated activity."""

    @overload
    def __call__(
        self,
        fn: Callable[[ActivityContext[Any], InputT], Awaitable[T]],
        /,
    ) -> Handler[InputT, T]: ...
    @overload
    def __call__(
        self,
        fn: Callable[[InputT], Awaitable[T]],
        /,
    ) -> Handler[InputT, T]: ...

    @overload
    def __call__(
        self,
        fn: Callable[[ActivityContext[Any], InputT], T],
        /,
    ) -> Handler[InputT, T]: ...
    @overload
    def __call__(self, fn: Callable[[InputT], T], /) -> Handler[InputT, T]: ...


class App:
    """Collect handlers, schedules and resource factories for one application."""

    def __init__(self, name: str) -> None:
        """Create an empty registry for this application name."""
        self.name = name
        self.rates: dict[str, dict] = {}
        self.schedules: dict[str, dict] = {}
        self.manual_starts: dict[str, Callable] = {}
        self.handlers: dict[str, Handler] = {}
        self.hooks: dict[str, list[Any]] = {}

        self.subscriptions: dict[tuple[str, str], Subscription] = {}
        self.secret_providers: dict[str, Provider] = {}

    def secret_provider(
        self,
        name: str,
    ) -> Callable[[Provider], Provider]:
        """Register trusted worker code without adding a route to the catalog."""
        from .subscriptions import DefinitionConflict, valid_id  # noqa: PLC0415

        if not valid_id(name):
            msg = "Invalid secret provider name"
            raise ValueError(msg)

        def register(fn: Provider) -> Provider:
            if name in self.secret_providers:
                raise DefinitionConflict(name)
            if not inspect.iscoroutinefunction(fn):
                msg = "A secret provider must be async"
                raise TypeError(msg)
            self.secret_providers[name] = fn
            return fn

        return register

    def subscription(  # noqa: PLR0913 - explicit policy options
        self,
        name: str,
        version: str,
        source: RabbitMQ,
        *,
        on_invalid: InvalidPolicy = "hold",
        on_unmatched: UnmatchedPolicy = "ack",
        on_conflict: InvalidPolicy | None = None,
        concurrency: int = 1,
    ) -> Subscription:
        """Declare a versioned event source outside the workflow slot registry."""
        from .subscriptions import DefinitionConflict, Subscription  # noqa: PLC0415

        definition = Subscription(
            self,
            name,
            version,
            source,
            on_invalid,
            on_unmatched,
            on_conflict,
            concurrency,
        )
        key = (name, version)
        if key in self.subscriptions:
            raise DefinitionConflict(name)
        self.subscriptions[key] = definition
        return definition

    def rate_policy(self, name: str, *, rate: float, burst: int = 1) -> None:
        """Register a token bucket with a steady rate and initial burst."""
        if (
            not name
            or name in self.rates
            or not math.isfinite(rate)
            or rate <= 0
            or type(burst) is not int
            or burst < 1
        ):
            msg = "rate policy"
            raise ValueError(msg)
        self.rates[name] = {"rate": rate, "burst": burst}

    def schedule(
        self,
        name: str,
        handler: Handler,
        value: object,
        *,
        tenant: str = "default",
        **options: Unpack[ScheduleOptions],
    ) -> None:
        """Register a scheduled start for a workflow in this application."""
        if name in self.schedules or self.handlers.get(handler.name) is not handler:
            msg = "schedule handler"
            raise ValueError(msg)
        self.schedules[name] = schedule_definition(
            name,
            handler,
            value,
            tenant=tenant,
            **options,
        )

    def lifespan(self, *, pool: str) -> Callable:
        """Attach a resource factory to one activity pool."""

        def register(fn: Callable) -> Callable:
            if pool not in ("async_io", "blocking_io", "isolated"):
                raise ValueError(pool)
            self.hooks.setdefault(pool, []).append(asynccontextmanager(fn))
            return fn

        return register

    @asynccontextmanager
    async def resources(self, pool: str) -> AsyncGenerator[Any]:
        """Open pool resources and close them in reverse order."""
        async with AsyncExitStack() as stack:
            values = [
                await stack.enter_async_context(fn()) for fn in self.hooks.get(pool, [])
            ]
            yield tuple(values) if len(values) > 1 else next(iter(values), None)

    def _register(
        self,
        fn: Callable,
        kind: str,
        name: str | None,
        **policy: object,
    ) -> Handler:
        if not name:
            name = f"{fn.__module__}.{fn.__qualname__}"
            warnings.warn("implicit handler name changes when moved", stacklevel=2)
        if name in self.handlers:
            raise ValueError(name)
        h = Handler(fn, kind, name, policy)
        self.handlers[name] = h
        return h

    def workflow(  # noqa: PLR0913 - Keep the documented keyword options explicit.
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
    ) -> Any:  # noqa: ANN401 - Supports both bare and configured decorators.
        """Register an asynchronous workflow and its admission policy."""

        def register(f: Callable) -> Handler:
            deterministic(f)
            budgets = route(queue, version, priority, fairness_key)
            if concurrency_key is not None or concurrency_limit is not None:
                if (
                    concurrency_key is None
                    or type(concurrency_limit) is not int
                    or concurrency_limit < 1
                ):
                    msg = "concurrency"
                    raise ValueError(msg)
                budgets.update(
                    concurrency_key=selector(concurrency_key),
                    concurrency_limit=concurrency_limit,
                    limit_name=limit_name or name or f.__qualname__,
                )
            if lock_mode not in ("REJECT", "WAIT"):
                msg = "lock_mode"
                raise ValueError(msg)
            if lock_key:
                budgets.update(lock_key=selector(lock_key), lock_mode=lock_mode)
            for key, seconds in (
                ("queue_ms", queue_timeout),
                ("workflow_ms", workflow_timeout),
            ):
                if seconds is not None:
                    if not 0 < round(seconds * 1000) < 2**53:
                        msg = "timeout"
                        raise ValueError(msg)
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
        self,
        fn: Callable[[ActivityContext[Any], InputT], Awaitable[T]],
        /,
    ) -> Handler[InputT, T]: ...
    @overload
    def activity(
        self,
        fn: Callable[[InputT], Awaitable[T]],
        /,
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
        retry: RetryPolicy = DEFAULT_RETRY,
        reconcile: Callable | None = None,
        attempt_timeout: float | None = None,
        heartbeat_timeout: float | None = None,
    ) -> ActivityDecorator: ...

    def activity(  # noqa: PLR0913 - Keep the documented keyword options explicit.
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
        retry: RetryPolicy = DEFAULT_RETRY,
        reconcile: Callable | None = None,
        attempt_timeout: float | None = None,
        heartbeat_timeout: float | None = None,
    ) -> Any:
        """Register an activity and its optional reconciliation handler."""

        def register(f: Callable) -> Handler:
            limits = route(queue, version, priority, fairness_key)
            if rate_policy is not None or rate_key is not None:
                if rate_policy not in self.rates or not rate_key:
                    msg = "rate policy"
                    raise ValueError(msg)
                limits.update(rate_policy=rate_policy, rate_key=selector(rate_key))
            for key, seconds in (
                ("attempt_ms", attempt_timeout),
                ("heartbeat_ms", heartbeat_timeout),
            ):
                if seconds is not None:
                    if not 0 < round(seconds * 1000) < 2**53:
                        msg = "timeout"
                        raise ValueError(msg)
                    limits[key] = round(seconds * 1000)
            check = None
            if reconcile:
                check = self._register(
                    reconcile,
                    "reconcile",
                    (name or f.__qualname__) + ".check",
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
