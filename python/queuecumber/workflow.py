# SPDX-FileCopyrightText: Queuecumber contributors

"""Deterministic workflow commands, handlers and replay."""

from __future__ import annotations

import asyncio
import dis
import functools
import hashlib
import inspect
import json
import threading
import types
import weakref
from contextlib import suppress
from contextvars import ContextVar, copy_context
from dataclasses import dataclass, field, is_dataclass
from datetime import UTC, datetime
from decimal import Decimal
from enum import StrEnum
from typing import (
    TYPE_CHECKING,
    Any,
    get_type_hints,
)

from .activity import ActivityError, InputT, T, WorkflowFailed
from .codec import encode, schema_id, typed

if TYPE_CHECKING:
    from collections.abc import Awaitable, Callable, Generator, Iterator


class OnFailure(StrEnum):
    """Choose whether a failed compensation stops the remaining reversals."""

    STOP = "STOP"
    CONTINUE = "CONTINUE"


@dataclass(frozen=True)
class Outcome[T]:
    """Pair a child run ID with its result or failure."""

    run_id: str
    result: T | None = None
    error: WorkflowFailed | None = None


@dataclass(frozen=True)
class ChildHandle[T]:
    """Reference a child started during this workflow."""

    ctx: WorkflowContext
    step: str
    run_id: str
    output: type

    async def result(self) -> T:
        """Wait for the child and decode its terminal result."""
        value = await self.ctx.command(kind="wait_child", start=self.step)
        if value["status"] != "SUCCEEDED":
            raise WorkflowFailed(value["status"], value["value"])
        return typed(self.output, value["value"], decode=True)


@dataclass(frozen=True)
class ChildCall[T]:
    """Describe a child invocation before it is scheduled."""

    handler: Handler[Any, T]
    value: Any

    def invocation(self) -> dict:
        """Build the serialized child request with its registration ID."""
        return {
            "handler": self.handler.name,
            "registration": self.handler.registration,
            "input": json.loads(encode(self.value)),
        }

    async def invoke(self) -> T:
        """Start the child and wait for its result."""
        ctx = _current.get()
        if ctx is None:
            msg = "outside workflow"
            raise RuntimeError(msg)
        return await (await ctx.spawn(self)).result()

    def __await__(self) -> Generator[Any, None, T]:
        """Delegate direct awaits to the child invocation."""
        return self.invoke().__await__()


class Suspend(BaseException):
    """Yield control when the workflow needs another recorded event."""


class Diverged(BaseException):
    """Stop replay at the first incompatible decision."""


def _instructions(code: types.CodeType) -> Iterator[dis.Instruction]:
    for const in code.co_consts:
        if isinstance(const, types.CodeType):
            if const.co_name != "<genexpr>":
                msg = "unsupported nested function"
                raise ValueError(msg)
            yield from _instructions(const)
    yield from dis.get_instructions(code)


_MISSING = object()
_ALLOWED_GLOBALS = {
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
_FORBIDDEN_OPS = {
    "IMPORT_NAME",
    "BUILD_SET",
    "SET_UPDATE",
    "STORE_GLOBAL",
    "STORE_DEREF",
    "BEFORE_ASYNC_WITH",
}
_ALLOWED_METHODS = {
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


@dataclass(slots=True)
class _ValidationSnapshot:
    codes: list[tuple[weakref.ReferenceType[Callable], types.CodeType]] = field(
        default_factory=list,
    )
    cells: list[tuple[types.CellType, Any]] = field(default_factory=list)
    bindings: list[tuple[dict[str, Any], str, Any]] = field(default_factory=list)

    def valid(self) -> bool:
        for ref, code in self.codes:
            fn = ref()
            if fn is None or fn.__code__ is not code:
                return False
        for cell, value in self.cells:
            if _cell_value(cell) is not value:
                return False
        for namespace, name, value in self.bindings:
            if namespace.get(name, _MISSING) is not value:
                return False
        return True


_validated_snapshots: weakref.WeakKeyDictionary[Callable, _ValidationSnapshot] = (
    weakref.WeakKeyDictionary()
)


def _cell_value(cell: types.CellType) -> Any:  # noqa: ANN401
    try:
        return cell.cell_contents
    except ValueError:
        return _MISSING


@functools.lru_cache(maxsize=512)
def _analyze_code(code: types.CodeType) -> tuple[str, ...]:
    names: list[str] = []
    seen_names: set[str] = set()
    cellvars = set(code.co_cellvars)
    for ins in _instructions(code):
        if ins.opname in {"LOAD_GLOBAL", "LOAD_DEREF"}:
            name = ins.argval
            if name not in cellvars and name not in seen_names:
                seen_names.add(name)
                names.append(name)
        elif ins.opname in _FORBIDDEN_OPS:
            raise ValueError("unsupported workflow operation " + ins.opname)
        elif ins.opname == "LOAD_ATTR" and (
            ins.argval.startswith("_")
            or ((ins.arg or 0) & 1 and ins.argval not in _ALLOWED_METHODS)
        ):
            msg = "unsupported workflow method"
            raise ValueError(msg)
    return tuple(names)


def _validate_deterministic(
    fn: Callable,
    seen: set[Callable],
    snapshot: _ValidationSnapshot,
) -> None:
    if fn in seen:
        return
    seen.add(fn)
    code = fn.__code__
    snapshot.codes.append((weakref.ref(fn), code))
    names = _analyze_code(code)
    if fn.__closure__:
        snapshot.cells.extend((cell, _cell_value(cell)) for cell in fn.__closure__)
    closure = inspect.getclosurevars(fn)
    scope = {**closure.builtins, **closure.globals, **closure.nonlocals}
    for name in names:
        snapshot.bindings.append(
            (fn.__globals__, name, fn.__globals__.get(name, _MISSING)),
        )
        obj = scope.get(name, fn.__globals__.get(name))
        if isinstance(obj, Handler) or (isinstance(obj, type) and is_dataclass(obj)):
            continue
        if inspect.isfunction(obj) and not inspect.iscoroutinefunction(obj):
            _validate_deterministic(obj, seen, snapshot)
            continue
        if name in _ALLOWED_GLOBALS and obj is _ALLOWED_GLOBALS[name]:
            continue
        raise ValueError("unsupported workflow reference " + name)


def deterministic(fn: Callable, seen: frozenset = frozenset()) -> None:
    """Reject operations outside the supported replay subset."""
    if not seen:
        cached = _validated_snapshots.get(fn)
        if cached is not None and cached.valid():
            return
    snapshot = _ValidationSnapshot()
    _validate_deterministic(fn, set(seen), snapshot)
    if not seen:
        _validated_snapshots[fn] = snapshot


@dataclass(slots=True)
class Replay:
    """Indexed decisions from the worker or a local test fixture."""

    revision: int
    commands: list[tuple[int, dict]]
    answers: dict[str, dict]
    terminal: tuple[int, dict] | None = None

    @classmethod
    def from_events(cls, history: list[dict]) -> Replay:
        """Index raw events for standalone replay without a worker."""
        terminal = (
            (len(history), history[-1])
            if history
            and history[-1]["event"] in ("WorkflowSucceeded", "WorkflowFailed")
            else None
        )
        commands = [
            (i, {k: v for k, v in e.items() if k not in ("seq", "at", "attempt")})
            for i, e in enumerate(history, 1)
            if e["event"] == "CommandRecorded"
        ]
        answers = {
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
        return cls(len(history), commands, answers, terminal)


def _journal_value(payload: bytes) -> object:
    """Decode a journal entry using PostgreSQL's JSONB number representation."""

    def number(token: str) -> tuple[Decimal, bool]:
        # JSONB drops the sign of zero but retains the scale of 1.0.
        # Tuples distinguish numbers from booleans and all other JSON values.
        value = Decimal(token)
        return value, int(value.as_tuple().exponent) < 0

    return json.loads(payload, parse_int=number, parse_float=number)


def _same_journal_value(expected: dict, actual: dict) -> bool:
    recorded, current = encode(expected), encode(actual)
    return recorded == current or _journal_value(recorded) == _journal_value(current)


class WorkflowContext:
    """Replay recorded commands and collect the next durable decision."""

    def __init__(self, run_id: str, history: list[dict] | Replay) -> None:
        """Bind the indexed history for deterministic replay."""
        replay = Replay.from_events(history) if isinstance(history, list) else history
        self.run_id = run_id
        self.terminal = replay.terminal
        self.commands = replay.commands
        self.answers = replay.answers
        self.pos = 0
        self.signals: tuple[type, ...] = ()
        self.registry: dict[str, str] = {}
        self.pending: list[dict] = []
        self.decision: dict = {}

    def mismatch(self, seq: int, old: dict, new: dict) -> None:
        """Record the first divergence and abort this activation."""

        def summary(x: dict) -> str:
            return (
                str(x.get("handler", x.get("kind", "return")))
                + "/"
                + hashlib.sha256(encode(x)).hexdigest()[:12]
            )

        from .settings import application_settings  # noqa: PLC0415

        self.decision = {
            "divergence": {
                "seq": seq,
                "expected": summary(old),
                "actual": summary(new),
                "location": f"{application_settings().build}/s{self.pos + 1}",
            },
        }
        raise Diverged

    def _check_command(self, cmd: dict) -> tuple[int, dict]:
        seq, old = self.commands[self.pos]
        previous = {k: v for k, v in old.items() if k != "event"}
        if (
            "registration" in previous
            and "registration" not in cmd
            and "handler" in cmd
        ):
            cmd["registration"] = self.registry.get(cmd["handler"])
        if not _same_journal_value(previous, cmd):
            self.mismatch(seq, previous, cmd)
        return seq, previous

    # Each replayed command has its own payload type.
    async def command(self, **params: object) -> Any:  # noqa: ANN401
        """Reuse a recorded result or emit the next command."""
        if self.decision:
            raise Suspend
        step = f"s{self.pos + 1}"
        cmd: dict[str, Any] = {"step_id": step, **params}
        if self.pos >= len(self.commands):
            if self.terminal:
                self.mismatch(*self.terminal, cmd)
            self.decision = {"command": cmd}
            raise Suspend
        seq, previous = self._check_command(cmd)
        self.pos += 1
        if step not in self.answers:
            self.decision = {"waiting": True}
            raise Suspend
        event = self.answers[step]
        if event["event"] == "ActivityFailed":
            raise ActivityError(event["value"])
        if event["event"] == "SignalTimedOut" and cmd.get("kind") == "wait_signal":
            raise TimeoutError
        if (event["event"] == "TimerFired") != ("duration_ms" in cmd):
            self.mismatch(seq, previous, event)
        return event.get("value")

    async def now(self) -> datetime:
        """Read the recorded workflow clock."""
        return datetime.fromtimestamp(
            (await self.command(kind="read_clock")) / 1000,
            UTC,
        )

    async def spawn(self, call: ChildCall[T]) -> ChildHandle[T]:
        """Start a child and return a handle without waiting for completion."""
        child = await self.command(kind="start_child", **call.invocation())
        return ChildHandle(self, f"s{self.pos}", child, call.handler.output)

    async def gather(
        self,
        *calls: ChildCall[T],
        concurrency: int | None = None,
    ) -> list[Outcome[T]]:
        """Collect ordered child outcomes with an optional concurrency window."""
        if concurrency is not None and (
            type(concurrency) is not int or not 0 < concurrency < 2**31
        ):
            msg = "window"
            raise ValueError(msg)
        if not calls:
            return []
        branches = [
            dict(step_id=f"s{self.pos + 1}/b{i}", **call.invocation())
            for i, call in enumerate(calls)
        ]
        data = await self.command(
            kind="gather",
            branches=branches,
            concurrency=concurrency or len(calls),
        )
        return [
            Outcome(
                row["run_id"],
                typed(call.handler.output, row["value"], decode=True),
            )
            if row["status"] == "SUCCEEDED"
            else Outcome(
                row["run_id"],
                error=WorkflowFailed(row["status"], row["value"]),
            )
            for call, row in zip(calls, data, strict=True)
        ]

    # Durable timer recorded in workflow history.
    async def wait_signal(self, schema: type[T], *, timeout: float | None = None) -> T:  # noqa: ASYNC109
        """Wait for a declared signal or raise TimeoutError when it expires."""
        if timeout is not None and timeout < 0:
            msg = "timeout"
            raise ValueError(msg)
        if schema not in self.signals:
            msg = "undeclared signal"
            raise ValueError(msg)
        return typed(
            schema,
            await self.command(
                kind="wait_signal",
                schema=schema_id(schema),
                timeout_ms=None if timeout is None else round(timeout * 1000),
            ),
            decode=True,
        )

    def defer(
        self,
        handler: Handler[InputT, Any],
        value: InputT,
        *,
        on_failure: OnFailure = OnFailure.STOP,
    ) -> None:
        """Register a reversal for a completed business operation."""
        if self.decision:
            raise Suspend
        if handler.kind != "activity":
            msg = "activity required"
            raise TypeError(msg)
        cmd = {
            "kind": "defer_compensation",
            "step_id": f"s{self.pos + 1}",
            "handler": handler.name,
            "registration": handler.registration,
            "input": json.loads(encode(typed(handler.input, value))),
            "on_failure": OnFailure(on_failure).value,
        }
        if self.pos < len(self.commands):
            self._check_command(cmd)
        else:
            if self.terminal:
                self.mismatch(*self.terminal, cmd)
            self.pending.append(cmd)
        self.pos += 1

    async def compensate(self) -> None:
        """Request pending reversals in reverse registration order."""
        await self.command(kind="compensate")

    async def sleep(self, *, seconds: float) -> None:
        """Suspend until the durable timer fires."""
        if not 0 <= seconds < 2**53:
            msg = "duration"
            raise ValueError(msg)
        await self.command(kind="sleep", duration_ms=round(seconds * 1000))


_current: ContextVar[WorkflowContext | None] = ContextVar("workflow", default=None)


class Handler[InputT, T]:
    """Bind a typed function to its registered execution policy."""

    def __init__(self, fn: Callable, kind: str, name: str, policy: dict) -> None:
        """Resolve annotations and compute the registration fingerprint."""
        self.fn = fn
        self.kind = kind
        self.name = name
        hints = get_type_hints(fn)
        params = list(inspect.signature(fn).parameters)
        self.is_async = inspect.iscoroutinefunction(fn)
        if len(params) not in (1, 2):
            msg = "handler signature"
            raise TypeError(msg)
        pool = policy.pop("pool", None)
        if kind == "workflow":
            if not self.is_async:
                msg = "async workflow required"
                raise TypeError(msg)
            pool = "workflow"
        else:
            pool = (
                pool
                if pool is not None
                else ("async_io" if self.is_async else "isolated")
            )
            if pool not in ("isolated", "async_io" if self.is_async else "blocking_io"):
                msg = "incompatible activity pool"
                raise ValueError(msg)
        self.inject = len(params) > 1
        self.input = hints[params[-1]]
        self.output = hints["return"]
        self.signals: tuple[type, ...] = policy.pop("signals", ())
        self.deduplication_key: Callable | None = policy.pop("deduplication_key", None)
        if self.deduplication_key:
            deterministic(self.deduplication_key)
            code = self.deduplication_key.__code__
            policy["key_version"] = hashlib.sha256(
                code.co_code + repr((code.co_names, code.co_consts)).encode(),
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
        """Create a child call or schedule an activity in the current workflow."""
        typed(self.input, value)
        ctx = _current.get()
        if ctx is not None and self.kind == "workflow":
            return ChildCall(self, value)
        if ctx is None or self.kind != "activity":
            msg = "activity requires workflow"
            raise RuntimeError(msg)
        ctx.registry[self.name] = self.registration

        async def invoke(ctx: WorkflowContext) -> T:
            return typed(
                self.output,
                await ctx.command(handler=self.name, input=json.loads(encode(value))),
                decode=True,
            )

        return invoke(ctx)

    async def invoke(self, ctx: object, value: object) -> T:
        """Decode the input, call the handler and validate the result."""
        arg = typed(self.input, value, decode=True)
        args = (ctx, arg) if self.inject else (arg,)
        if self.is_async:
            result = await self.fn(*args)
        else:
            loop = asyncio.get_running_loop()
            # The worker and cancellation race to claim this invocation once.
            # A queued call can be skipped. A running call still owns its slot.
            claimed = threading.Lock()

            def _run_sync() -> object:
                if claimed.acquire(blocking=False):
                    return self.fn(*args)
                return None

            future = loop.run_in_executor(None, copy_context().run, _run_sync)
            try:
                result = await asyncio.shield(future)
            except asyncio.CancelledError:
                if claimed.acquire(blocking=False):
                    future.cancel()
                else:
                    while not future.done():
                        with suppress(asyncio.CancelledError, Exception):
                            await asyncio.shield(future)
                    if not future.cancelled():
                        future.exception()
                raise
        return typed(self.output, result)


def _pending_decision(ctx: WorkflowContext) -> dict:
    if ctx.pending and "divergence" not in ctx.decision:
        ctx.decision["deferred"] = ctx.pending
    return ctx.decision


async def activate(
    h: Handler,
    value: object,
    history: list[dict] | Replay,
    run_id: str,
) -> dict:
    """Replay history until the next command or terminal outcome."""
    ctx = WorkflowContext(run_id, history)
    ctx.signals = h.signals
    token = _current.set(ctx)
    try:
        try:
            deterministic(h.fn)
            result = await h.invoke(ctx, value)
            outcome: dict[str, Any] = {"success": result}
        except Exception as exc:  # noqa: BLE001 - Record user failures for replay.
            outcome = {"failure": type(exc).__name__}
        if ctx.decision:
            return _pending_decision(ctx)
        if ctx.pos < len(ctx.commands):
            seq, old = ctx.commands[ctx.pos]
            ctx.mismatch(seq, old, outcome)
        if ctx.terminal:
            seq, final = ctx.terminal
            old = {
                "success"
                if final["event"] == "WorkflowSucceeded"
                else "failure": final["value"],
            }
            if not _same_journal_value(old, outcome):
                ctx.mismatch(seq, old, outcome)
        if ctx.pending:
            outcome["deferred"] = ctx.pending
    except Suspend, Diverged:
        return _pending_decision(ctx)
    else:
        return outcome
    finally:
        _current.reset(token)
