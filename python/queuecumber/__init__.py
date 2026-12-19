from __future__ import annotations

import asyncio
from .scheduling import selector, route, schedule_definition
import os
import types
from enum import StrEnum
from datetime import datetime, UTC
from typing import get_origin, get_args
import dis
import hashlib
import inspect
import json
import math
import warnings
from collections.abc import AsyncGenerator, Callable, Awaitable
from contextlib import AsyncExitStack, asynccontextmanager, contextmanager
from contextvars import ContextVar
from dataclasses import asdict, dataclass, fields, is_dataclass
from typing import Protocol, overload, Any, Generic, TypeVar, get_type_hints

T = TypeVar("T")
InputT = TypeVar("InputT")


class ActivityError(Exception):
    def __init__(self, code: str):
        self.code = code
        super().__init__(code)


class OnFailure(StrEnum):
    STOP = "STOP"
    CONTINUE = "CONTINUE"


@dataclass(frozen=True)
class Outcome(Generic[T]):
    run_id: str
    result: T | None = None
    error: WorkflowFailed | None = None


@dataclass(frozen=True)
class ChildHandle(Generic[T]):
    ctx: WorkflowContext
    step: str
    run_id: str
    output: type

    async def result(self) -> T:
        value = await self.ctx.command(kind="wait_child", start=self.step)
        if value["status"] != "SUCCEEDED":
            raise WorkflowFailed(value["status"], value["value"])
        return typed(self.output, value["value"], True)


@dataclass(frozen=True)
class ChildCall(Generic[T]):
    handler: Handler[Any, T]
    value: Any

    def invocation(self) -> dict:
        return dict(
            handler=self.handler.name,
            registration=self.handler.registration,
            input=json.loads(encode(self.value)),
        )

    async def invoke(self) -> T:
        ctx = _current.get()
        if ctx is None:
            raise RuntimeError("outside workflow")
        return await (await ctx.spawn(self)).result()

    def __await__(self):
        return self.invoke().__await__()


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


def encode(value: Any) -> bytes:
    return json.dumps(
        value,
        default=asdict,
        ensure_ascii=False,
        allow_nan=False,
        sort_keys=True,
        separators=(",", ":"),
    ).encode()


def typed(schema: type, value: Any, decode: bool = False) -> Any:
    if get_origin(schema) is list:
        if not isinstance(value, list):
            raise TypeError(schema)
        return [typed(get_args(schema)[0], v, decode) for v in value]
    if is_dataclass(schema):
        if decode and isinstance(value, dict):
            hints = get_type_hints(schema)
            value = schema(**{k: typed(hints[k], v, True) for k, v in value.items()})
        if type(value) is not schema:
            raise TypeError(schema)
        for f in fields(schema):
            typed(get_type_hints(schema)[f.name], getattr(value, f.name))
    elif type(value) is not schema:
        raise TypeError(schema)
    return value


def schema_id(t: type) -> str:
    if get_origin(t) is list:
        return "list[" + schema_id(get_args(t)[0]) + "]"
    return (
        t.__module__
        + "."
        + t.__qualname__
        + (":" + str(get_type_hints(t)) if is_dataclass(t) else "")
    )


class Suspend(BaseException):
    pass


class Diverged(BaseException):
    pass


def deterministic(fn: Callable, seen: frozenset = frozenset()) -> None:
    if fn in seen:
        return
    seen = seen | {fn}
    allowed = {
        "range": range,
        "ActivityError": ActivityError,
        "WorkflowFailed": WorkflowFailed,
        "OnFailure": OnFailure,
        "int": int,
        "bool": bool,
        "list": list,
        "enumerate": enumerate,
        "ValueError": ValueError,
        "TimeoutError": TimeoutError,
        "str": str,
        "len": len,
    }
    closure = inspect.getclosurevars(fn)
    scope = {**closure.builtins, **closure.globals, **closure.nonlocals}

    def instructions(code: types.CodeType):
        for const in code.co_consts:
            if isinstance(const, types.CodeType):
                if const.co_name != "<genexpr>":
                    raise ValueError("unsupported nested function")
                yield from instructions(const)
        yield from dis.get_instructions(code)

    for ins in instructions(fn.__code__):
        if ins.opname in {"LOAD_GLOBAL", "LOAD_DEREF"}:
            name = ins.argval
            obj = scope.get(name, fn.__globals__.get(name))
            if isinstance(obj, Handler) or (
                isinstance(obj, type) and is_dataclass(obj)
            ):
                continue
            if inspect.isfunction(obj) and not inspect.iscoroutinefunction(obj):
                deterministic(obj, seen)
                continue
            if name in fn.__code__.co_cellvars:
                continue
            if name in allowed and obj is allowed[name]:
                continue
            raise ValueError("unsupported workflow reference " + name)
        if ins.opname in {
            "IMPORT_NAME",
            "BUILD_SET",
            "SET_UPDATE",
            "STORE_GLOBAL",
            "STORE_DEREF",
            "BEFORE_ASYNC_WITH",
        }:
            raise ValueError("unsupported workflow operation " + ins.opname)
        if ins.opname == "LOAD_ATTR" and (
            ins.argval.startswith("_")
            or (
                (ins.arg or 0) & 1
                and ins.argval
                not in {
                    "sleep",
                    "wait_signal",
                    "spawn",
                    "gather",
                    "result",
                    "defer",
                    "compensate",
                    "now",
                    "append",
                    "from_outcomes",
                }
            )
        ):
            raise ValueError("unsupported workflow method")


class WorkflowContext:
    def __init__(self, run_id: str, history: list[dict]):
        self.run_id = run_id
        self.terminal = (
            (len(history), history[-1])
            if history
            and history[-1]["event"] in ("WorkflowSucceeded", "WorkflowFailed")
            else None
        )
        self.commands = [
            (i, {k: v for k, v in e.items() if k not in ("seq", "at", "attempt")})
            for i, e in enumerate(history, 1)
            if e["event"] == "CommandRecorded"
        ]
        self.answers = {
            e["step_id"]: e
            for e in history
            if e["event"]
            in (
                "ActivitySucceeded",
                "TimerFired",
                "ActivityFailed",
                "ClockRead",
                "SignalConsumed",
                "GatherCompleted",
                "ChildResult",
                "Compensated",
                "ChildStarted",
                "SignalTimedOut",
            )
        }
        self.pos = 0
        self.signals: tuple[type, ...] = ()
        self.registry: dict[str, str] = {}
        self.pending: list[dict] = []
        self.decision: dict = {}

    def mismatch(self, seq: int, old: dict, new: dict) -> None:
        def summary(x: dict) -> str:
            return (
                str(x.get("handler", x.get("kind", "return")))
                + "/"
                + hashlib.sha256(encode(x)).hexdigest()[:12]
            )

        self.decision = {
            "divergence": {
                "seq": seq,
                "expected": summary(old),
                "actual": summary(new),
                "location": f"{os.getenv('QUEUECUMBER_BUILD', '001')}/s{self.pos + 1}",
            }
        }
        raise Diverged

    async def command(self, **params: Any) -> Any:
        if self.decision:
            raise Suspend
        step = f"s{self.pos + 1}"
        cmd = {"step_id": step, **params}
        if self.pos >= len(self.commands):
            if self.terminal:
                self.mismatch(*self.terminal, cmd)
            self.decision = {"command": cmd}
            raise Suspend
        seq, old = self.commands[self.pos]
        previous = {k: v for k, v in old.items() if k != "event"}
        if (
            "registration" in previous
            and "registration" not in cmd
            and "handler" in cmd
        ):
            cmd["registration"] = params.get(
                "registration", self.registry.get(cmd["handler"])
            )
        if encode(previous) != encode(cmd):
            self.mismatch(seq, previous, cmd)
        self.pos += 1
        if step not in self.answers:
            self.decision = {"waiting": True}
            raise Suspend
        event = self.answers[step]
        if event["event"] == "ActivityFailed":
            raise ActivityError(event["value"])
        if event["event"] == "SignalTimedOut" and cmd.get("kind") == "wait_signal":
            raise TimeoutError()
        if (event["event"] == "TimerFired") != ("duration_ms" in cmd):
            self.mismatch(seq, previous, event)
        return event.get("value")

    async def now(self) -> datetime:
        return datetime.fromtimestamp(
            (await self.command(kind="read_clock")) / 1000, UTC
        )

    async def spawn(self, call: ChildCall[T]) -> ChildHandle[T]:
        child = await self.command(kind="start_child", **call.invocation())
        return ChildHandle(self, f"s{self.pos}", child, call.handler.output)

    async def gather(
        self, *calls: ChildCall[T], concurrency: int | None = None
    ) -> list[Outcome[T]]:
        if concurrency is not None and (
            type(concurrency) is not int or not 0 < concurrency < 2**31
        ):
            raise ValueError("window")
        if not calls:
            return []
        branches = [
            dict(step_id=f"s{self.pos + 1}/b{i}", **call.invocation())
            for i, call in enumerate(calls)
        ]
        data = await self.command(
            kind="gather", branches=branches, concurrency=concurrency or len(calls)
        )
        return [
            Outcome(row["run_id"], typed(call.handler.output, row["value"], True))
            if row["status"] == "SUCCEEDED"
            else Outcome(
                row["run_id"], error=WorkflowFailed(row["status"], row["value"])
            )
            for call, row in zip(calls, data, strict=True)
        ]

    async def wait_signal(self, schema: type[T], *, timeout: float | None = None) -> T:
        if timeout is not None and timeout < 0:
            raise ValueError("timeout")
        if schema not in self.signals:
            raise ValueError("undeclared signal")
        return typed(
            schema,
            await self.command(
                kind="wait_signal",
                schema=schema_id(schema),
                timeout_ms=None if timeout is None else round(timeout * 1000),
            ),
            True,
        )

    def defer(
        self,
        handler: Handler[InputT, Any],
        value: InputT,
        *,
        on_failure: OnFailure = OnFailure.STOP,
    ) -> None:
        if self.decision:
            raise Suspend
        if handler.kind != "activity":
            raise TypeError("activity required")
        cmd = dict(
            kind="defer_compensation",
            step_id=f"s{self.pos + 1}",
            handler=handler.name,
            registration=handler.registration,
            input=json.loads(encode(typed(handler.input, value))),
            on_failure=OnFailure(on_failure).value,
        )
        if self.pos < len(self.commands):
            seq, old = self.commands[self.pos]
            if old != dict(event="CommandRecorded", **cmd):
                self.mismatch(seq, old, cmd)
        else:
            if self.terminal:
                self.mismatch(*self.terminal, cmd)
            self.pending.append(cmd)
        self.pos += 1

    async def compensate(self) -> None:
        await self.command(kind="compensate")

    async def sleep(self, *, seconds: float) -> None:
        if not 0 <= seconds < 2**53:
            raise ValueError("duration")
        await self.command(kind="sleep", duration_ms=round(seconds * 1000))


_current: ContextVar[WorkflowContext | None] = ContextVar("workflow", default=None)


class Handler(Generic[InputT, T]):
    def __init__(self, fn: Callable, kind: str, name: str, policy: dict):
        self.fn = fn
        self.kind = kind
        self.name = name
        hints = get_type_hints(fn)
        params = list(inspect.signature(fn).parameters)
        self.is_async = inspect.iscoroutinefunction(fn)
        if len(params) not in (1, 2):
            raise TypeError("handler signature")
        pool = policy.pop("pool", None)
        if kind == "workflow":
            if not self.is_async:
                raise TypeError("async workflow required")
            pool = "workflow"
        else:
            pool = (
                pool
                if pool is not None
                else ("async_io" if self.is_async else "isolated")
            )
            if pool not in ("isolated", "async_io" if self.is_async else "blocking_io"):
                raise ValueError("incompatible activity pool")
        self.inject = len(params) == 2
        self.input = hints[params[-1]]
        self.output = hints["return"]
        self.signals: tuple[type, ...] = policy.pop("signals", ())
        self.deduplication_key: Callable | None = policy.pop("deduplication_key", None)
        if self.deduplication_key:
            deterministic(self.deduplication_key)
            code = self.deduplication_key.__code__
            policy["key_version"] = hashlib.sha256(
                code.co_code + repr((code.co_names, code.co_consts)).encode()
            ).hexdigest()
        self.definition: dict[str, Any] = dict(
            kind=kind,
            name=name,
            version=policy.pop("version", "1"),
            signals=[schema_id(t) for t in self.signals],
            pool=pool,
            input=schema_id(self.input),
            output=schema_id(self.output),
            **policy,
        )
        self.registration = hashlib.sha256(encode(self.definition)).hexdigest()
        self.definition["registration"] = self.registration

    def __call__(self, value: InputT) -> Awaitable[T]:
        typed(self.input, value)
        ctx = _current.get()
        if ctx is not None and self.kind == "workflow":
            return ChildCall(self, value)
        if ctx is None or self.kind != "activity":
            raise RuntimeError("activity requires workflow")
        ctx.registry[self.name] = self.registration

        async def invoke() -> T:
            assert ctx is not None
            return typed(
                self.output,
                await ctx.command(handler=self.name, input=json.loads(encode(value))),
                True,
            )

        return invoke()

    async def invoke(self, ctx: Any, value: Any) -> T:
        arg = typed(self.input, value, True)
        args = (ctx, arg) if self.inject else (arg,)
        if self.is_async:
            result = await self.fn(*args)
        else:
            result = await asyncio.to_thread(self.fn, *args)
        return typed(self.output, result)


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


async def activate(h: Handler, value: Any, history: list[dict], run_id: str) -> dict:
    ctx = WorkflowContext(run_id, history)
    ctx.signals = h.signals
    token = _current.set(ctx)
    try:
        try:
            deterministic(h.fn)
            result = await h.invoke(ctx, value)
            outcome: dict[str, Any] = {"success": result}
        except Exception as exc:
            outcome = {"failure": type(exc).__name__}
        if ctx.decision:
            raise Suspend
        if ctx.pos < len(ctx.commands):
            seq, old = ctx.commands[ctx.pos]
            ctx.mismatch(seq, old, outcome)
        if ctx.terminal:
            _, final = ctx.terminal
            old = {
                "success"
                if final["event"] == "WorkflowSucceeded"
                else "failure": final["value"]
            }
            if encode(old) != encode(outcome):
                ctx.mismatch(len(history), old, outcome)
        if ctx.pending:
            outcome["deferred"] = ctx.pending
        return outcome
    except (Suspend, Diverged):
        if ctx.pending and "divergence" not in ctx.decision:
            ctx.decision["deferred"] = ctx.pending
        return ctx.decision
    finally:
        _current.reset(token)


from .client import Client as Client, RunHandle as RunHandle  # noqa: E402
