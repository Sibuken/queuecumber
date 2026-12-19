from __future__ import annotations

import dis
import hashlib
import inspect
import json
import math
import warnings
from collections.abc import Callable, Awaitable
from contextlib import asynccontextmanager
from contextvars import ContextVar
from dataclasses import asdict, dataclass, fields, is_dataclass
from typing import Protocol, overload, Any, Generic, TypeVar, get_type_hints

T = TypeVar("T")
InputT = TypeVar("InputT")


class ActivityError(Exception):
    pass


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
    if is_dataclass(schema):
        if decode and isinstance(value, dict):
            value = schema(**value)
        if type(value) is not schema:
            raise TypeError(schema)
        for f in fields(schema):
            typed(get_type_hints(schema)[f.name], getattr(value, f.name))
    elif type(value) is not schema:
        raise TypeError(schema)
    return value


def schema_id(t: type) -> str:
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


def deterministic(fn: Callable) -> None:
    allowed = {
        "range": range,
        "ValueError": ValueError,
        "TimeoutError": TimeoutError,
        "str": str,
        "len": len,
    }
    closure = inspect.getclosurevars(fn)
    scope = {**closure.builtins, **closure.globals, **closure.nonlocals}
    for ins in dis.get_instructions(fn):
        if ins.opname in {"LOAD_GLOBAL", "LOAD_DEREF"}:
            name = ins.argval
            obj = scope.get(name)
            if isinstance(obj, Handler) and obj.kind == "activity":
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
            "MAKE_FUNCTION",
            "BEFORE_ASYNC_WITH",
            "PUSH_EXC_INFO",
        }:
            raise ValueError("unsupported workflow operation " + ins.opname)
        if ins.opname == "LOAD_ATTR" and (
            ins.argval.startswith("_") or ((ins.arg or 0) & 1 and ins.argval != "sleep")
        ):
            raise ValueError("unsupported workflow method")


class WorkflowContext:
    def __init__(self, run_id: str, history: list[dict]):
        self.run_id = run_id
        self.commands = [
            (i, e) for i, e in enumerate(history, 1) if e["event"] == "CommandRecorded"
        ]
        self.answers = {
            e["step_id"]: e
            for e in history
            if e["event"] in ("ActivitySucceeded", "TimerFired", "ActivityFailed")
        }
        self.pos = 0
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
                "location": f"001/s{self.pos + 1}",
            }
        }
        raise Diverged

    async def command(self, **params: Any) -> Any:
        step = f"s{self.pos + 1}"
        cmd = {"step_id": step, **params}
        if self.pos == len(self.commands):
            self.decision = {"command": cmd}
            raise Suspend
        seq, old = self.commands[self.pos]
        previous = {k: v for k, v in old.items() if k != "event"}
        if encode(previous) != encode(cmd):
            self.mismatch(seq, previous, cmd)
        self.pos += 1
        if step not in self.answers:
            self.decision = {"waiting": True}
            raise Suspend
        event = self.answers[step]
        if event["event"] == "ActivityFailed":
            raise ActivityError(event["value"])
        if (event["event"] == "TimerFired") != ("duration_ms" in cmd):
            self.mismatch(seq, previous, event)
        return event.get("value")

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
        if not inspect.iscoroutinefunction(fn) or len(params) not in (1, 2):
            raise TypeError("async handler signature")
        self.inject = len(params) == 2
        self.input = hints[params[-1]]
        self.output = hints["return"]
        self.definition: dict[str, Any] = dict(
            kind=kind,
            name=name,
            version="1",
            signals=[],
            pool="workflow" if kind == "workflow" else "async_io",
            input=schema_id(self.input),
            output=schema_id(self.output),
            **policy,
        )
        self.registration = hashlib.sha256(encode(self.definition)).hexdigest()
        self.definition["registration"] = self.registration

    def __call__(self, value: InputT) -> Awaitable[T]:
        typed(self.input, value)
        ctx = _current.get()
        if ctx is None or self.kind != "activity":
            raise RuntimeError("activity requires workflow")
        return ctx.command(handler=self.name, input=json.loads(encode(value)))

    async def invoke(self, ctx: Any, value: Any) -> T:
        arg = typed(self.input, value, True)
        result = await (self.fn(ctx, arg) if self.inject else self.fn(arg))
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


class App:
    def __init__(self, name: str):
        self.name = name
        self.handlers: dict[str, Handler] = {}
        self.hooks: dict[str, Any] = {}

    def lifespan(self, *, pool: str) -> Callable:
        def register(fn: Callable) -> Callable:
            if pool in self.hooks:
                raise ValueError(pool)
            self.hooks[pool] = asynccontextmanager(fn)
            return fn

        return register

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

    def workflow(self, fn: Callable | None = None, *, name: str | None = None) -> Any:
        def register(f: Callable) -> Handler:
            deterministic(f)
            return self._register(f, "workflow", name)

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
    def activity(
        self,
        fn: None = None,
        *,
        name: str | None = None,
        idempotent: bool = False,
        retry: RetryPolicy = RetryPolicy(),
        reconcile: Callable | None = None,
    ) -> ActivityDecorator: ...

    def activity(
        self,
        fn: Callable | None = None,
        *,
        name: str | None = None,
        idempotent: bool = False,
        retry: RetryPolicy = RetryPolicy(),
        reconcile: Callable | None = None,
    ) -> Any:
        def register(f: Callable) -> Handler:
            check = None
            if reconcile:
                check = self._register(
                    reconcile, "reconcile", (name or f.__qualname__) + ".check"
                ).name
            return self._register(
                f,
                "activity",
                name,
                idempotent=idempotent,
                retry=asdict(retry),
                reconcile=check,
            )

        return register(fn) if fn else register


async def activate(h: Handler, value: Any, history: list[dict], run_id: str) -> dict:
    ctx = WorkflowContext(run_id, history)
    token = _current.set(ctx)
    try:
        try:
            deterministic(h.fn)
            result = await h.invoke(ctx, value)
            outcome = {"success": result}
        except Exception as exc:
            outcome = {"failure": type(exc).__name__}
        if ctx.pos < len(ctx.commands):
            seq, old = ctx.commands[ctx.pos]
            ctx.mismatch(seq, old, outcome)
        if history and history[-1]["event"] in ("WorkflowSucceeded", "WorkflowFailed"):
            final = history[-1]
            old = {
                "success"
                if final["event"] == "WorkflowSucceeded"
                else "failure": final["value"]
            }
            if old != outcome:
                ctx.mismatch(len(history), old, outcome)
        return outcome
    except (Suspend, Diverged):
        return ctx.decision
    finally:
        _current.reset(token)


from .client import Client as Client, RunHandle as RunHandle  # noqa: E402
