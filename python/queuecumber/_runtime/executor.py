# SPDX-FileCopyrightText: Queuecumber contributors

"""Run Python handlers over the worker protocol."""

import asyncio
import collections
import gc
import hashlib
import json
import os
import socket
import sys
from contextlib import AsyncExitStack, suppress
from dataclasses import dataclass, field
from functools import partial
from threading import RLock
from typing import TYPE_CHECKING, TypedDict, Unpack
from uuid import uuid4

from queuecumber import (
    ActivityContext,
    ActivityError,
    EffectAbsent,
    TemporaryFailure,
    activate,
    diagnostics,
    encode,
)
from queuecumber.workflow import Replay

from . import executor_pb2 as p
from .registry import get_app

if TYPE_CHECKING:
    from collections.abc import Awaitable, Callable

    from queuecumber.workflow import Handler

MAJOR = 2
MAX = 8 << 20
_DEFAULT_HEARTBEAT_S = 0.25
_MIN_HEARTBEAT_S = 0.01
_CANCEL_GRACE_MIN_S = 0.5
_CANCEL_GRACE_MAX_S = 2.0
_ACK_ATTEMPTS = 3
_ACK_TIMEOUT_S = 10
_ACK_WINDOW_S = _ACK_ATTEMPTS * _ACK_TIMEOUT_S
_TRIM_DELAY_S = float(os.environ.get("QUEUECUMBER_MALLOC_TRIM_DELAY_S", "1.5"))


class _PoolResources(dict[str, object]):
    """Map pool names to their initialized lifespan resource objects."""


def _load_malloc_trim() -> Callable[[int], int] | None:
    if os.environ.get("QUEUECUMBER_MALLOC_TRIM") != "1":
        return None
    import ctypes  # noqa: PLC0415

    try:
        libc = ctypes.CDLL("libc.so.6")
        trim = libc.malloc_trim
        trim.argtypes = [ctypes.c_size_t]
        trim.restype = ctypes.c_int
    except OSError, AttributeError:
        return None
    return trim


def _set_event() -> asyncio.Event:
    event = asyncio.Event()
    event.set()
    return event


class ExecutorMessage(TypedDict, total=False):
    """Specify the outbound variants of the executor envelope."""

    register_executor: p.RegisterExecutor
    ready: p.Ready
    workflow_completion: p.WorkflowCompletion
    activity_completion: p.ActivityCompletion
    heartbeat: p.Heartbeat
    permit_request: p.PermitRequest
    permit_cancel: p.Token
    drained: p.Drained


def payload(schema: str, value: object) -> p.Payload:
    """Wrap encoded data with its schema identifier."""
    return p.Payload(codec="json", schema_id=schema, inline_data=encode(value))


def decode(data: p.Payload, schema: str) -> object:
    """Check the expected schema and decode an inline payload."""
    if (
        data.codec != "json"
        or data.schema_id != schema
        or data.WhichOneof("data") != "inline_data"
    ):
        msg = "payload"
        raise ValueError(msg)
    return json.loads(data.inline_data)


def commands(out: dict) -> bytes:
    """Attach the activity fingerprint and encode one ordered decision list."""
    batch = list(out.get("deferred", ()))
    if cmd := out.get("command"):
        if "kind" not in cmd:
            target = get_app().handlers[cmd["handler"]]
            cmd = cmd | {"registration": target.registration}
        batch.append(cmd)
    return encode(batch) if batch else b""


def history(activation: p.WorkflowActivation) -> Replay:
    """Reject partial revisions before invoking workflow code."""
    replay = Replay(**json.loads(activation.replay_json))
    if activation.more_pages or replay.revision != activation.base_revision:
        msg = "incomplete"
        raise ValueError(msg)
    return replay


async def execute(
    env: p.Envelope,
    resources: object,
    progress: Callable[[], None] | None = None,
    cancel: asyncio.Event | None = None,
    permit: Callable[[str, str], Awaitable[None]] | None = None,
) -> ExecutorMessage:
    """Run a task within its diagnostics context."""
    workflow = env.HasField("workflow_activation")
    request = env.workflow_activation if workflow else env.activity_task
    task = request.task
    t = task.token
    with diagnostics.context(
        t.run_id,
        t.attempt_id,
        task.handler,
        t.step_id,
        number=env.activity_task.attempt_number if not workflow else 1,
        previous=task.traceparent.split("-")[1] if task.traceparent else "",
    ):
        diagnostics.log("Started")
        reply = await invoke(env, resources, progress, cancel, permit)
        diagnostics.log("Finished")
        return reply


async def _run_workflow(
    env: p.Envelope,
    h: Handler,
    data: object,
    t: p.Token,
) -> ExecutorMessage:
    if h.kind != "workflow":
        msg = "pool"
        raise ValueError(msg)
    out = await activate(h, data, history(env.workflow_activation), t.run_id)
    res = p.WorkflowCompletion(
        token=t,
        base_revision=env.workflow_activation.base_revision,
    )
    res.commands_json = commands(out)
    if "success" in out:
        res.success.CopyFrom(payload(h.definition["output"], out["success"]))
    elif "failure" in out:
        res.failure.code = out["failure"]
    elif "divergence" in out:
        res.non_deterministic.CopyFrom(p.Divergence(**out["divergence"]))
    else:
        res.waiting.SetInParent()
    return {"workflow_completion": res}


async def invoke(
    env: p.Envelope,
    resources: object,
    progress: Callable[[], None] | None,
    cancel: asyncio.Event | None,
    permit: Callable[[str, str], Awaitable[None]] | None,
) -> ExecutorMessage:
    """Validate the task token and invoke the registered handler."""
    workflow = env.HasField("workflow_activation")
    task = (env.workflow_activation if workflow else env.activity_task).task
    t = task.token
    h = get_app().handlers[task.handler]
    if (
        h.registration != task.registration_id
        or not t.attempt_id
        or not 0 < t.epoch < 2**63
        or workflow != (not t.step_id)
    ):
        msg = "task"
        raise ValueError(msg)
    data = decode(task.input, h.definition["input"])
    if workflow:
        return await _run_workflow(env, h, data, t)
    if h.kind != ("reconcile" if env.activity_task.reconcile else "activity"):
        msg = "handler"
        raise ValueError(msg)
    result = p.ActivityCompletion(token=t)
    ctx = ActivityContext(
        resources,
        t.run_id,
        t.step_id,
        t.attempt_id,
        env.activity_task.effect_id,
        task.deadline_unix_ms,
        _progress=progress,
        _permit=permit,
        _loop=asyncio.get_running_loop(),
        _cancel=cancel,
    )
    try:
        value = await h.invoke(ctx, data)
        result.success.CopyFrom(payload(h.definition["output"], value))
    except ActivityError as error:
        result.failure.code = error.code
    except TemporaryFailure:
        result.failure.code = "TEMPORARY"
        result.failure.retryable = True
    except EffectAbsent:
        if env.activity_task.reconcile:
            result.failure.code = "EFFECT_ABSENT"
        else:
            result.unknown.code = "UNKNOWN"
    # User code may have applied the effect before failing.
    except Exception:  # noqa: BLE001
        result.unknown.code = "UNKNOWN"
    return {"activity_completion": result}


type _Permits = dict[str, asyncio.Future[p.PermitReply]]


@dataclass
class _ActiveTask:
    corr: str
    token: p.Token
    progress: asyncio.Event
    cancel: asyncio.Event
    heartbeat_timeout_s: float
    last_progress: float
    ack_future: asyncio.Future[p.Envelope]
    retried: bool = False
    task: asyncio.Task[ExecutorMessage] | None = None
    timed_out: bool = False
    cancel_deadline: float | None = None
    _progress_lock: RLock = field(default_factory=RLock)

    def heartbeat_expired(self, now: float) -> bool:
        with self._progress_lock:
            return (
                self.heartbeat_timeout_s > 0
                and now >= self.last_progress + self.heartbeat_timeout_s
            )

    def record_progress(self, loop: asyncio.AbstractEventLoop) -> None:
        # The monitor may already be queued. Publish the timestamp before
        # returning to the handler, including reports from blocking threads.
        with self._progress_lock:
            when = loop.time()
            if self.heartbeat_expired(when):
                return
            self.last_progress = when
        try:
            current = asyncio.get_running_loop()
        except RuntimeError:
            current = None
        if current is loop:
            self.progress.set()
        else:
            loop.call_soon_threadsafe(self.progress.set)

    async def completion(self) -> ExecutorMessage:
        """Keep a heartbeat timeout even if the handler catches CancelledError."""
        assert self.task is not None  # noqa: S101 - Set immediately before launch.
        try:
            result = await self.task
        except asyncio.CancelledError:
            if not self.timed_out:
                raise
        else:
            if not self.timed_out:
                return result
        return {
            "activity_completion": p.ActivityCompletion(
                token=self.token,
                unknown=p.Failure(code="HEARTBEAT_TIMEOUT"),
            ),
        }


@dataclass
class _Channel:
    session: str
    executor: str
    reader: asyncio.StreamReader
    writer: asyncio.StreamWriter
    slots: int = 1
    sequence: int = 0
    _write_lock: asyncio.Lock = field(default_factory=asyncio.Lock)
    _active: dict[str, _ActiveTask] = field(default_factory=dict)
    _retried_acks: collections.deque[tuple[float, bytes]] = field(
        default_factory=lambda: collections.deque(maxlen=64),
    )
    _workers: set[asyncio.Task[None]] = field(default_factory=set)
    _pending_permits: _Permits = field(default_factory=dict)
    _permit_tokens: dict[str, p.Token] = field(default_factory=dict)
    _heartbeat_changed: asyncio.Event = field(default_factory=asyncio.Event)
    _all_idle: asyncio.Event = field(default_factory=_set_event)
    _closing: bool = False
    _drain_corr: str | None = None
    _drain_event: asyncio.Event = field(default_factory=asyncio.Event)
    _fatal: BaseException | None = None
    _fatal_event: asyncio.Event = field(default_factory=asyncio.Event)
    _grace_s: float | None = None
    _malloc_trim: Callable[[int], int] | None = field(default_factory=_load_malloc_trim)
    _trim_handle: asyncio.TimerHandle | None = field(
        default=None,
        init=False,
        repr=False,
    )

    async def send(self, corr: str, **body: Unpack[ExecutorMessage]) -> None:
        b = p.Envelope(
            protocol_major=MAJOR,
            worker_session_id=self.session,
            executor_id=self.executor,
            correlation_id=corr,
            **body,
        ).SerializeToString()
        if not 0 < len(b) <= MAX:
            error_message = "size"
            raise ValueError(error_message)
        async with self._write_lock:
            self.writer.write(len(b).to_bytes(4, "big") + b)
            await self.writer.drain()

    async def receive(
        self,
    ) -> p.Envelope:
        n = int.from_bytes(await self.reader.readexactly(4), "big")
        if not 0 < n <= MAX:
            error_message = "size"
            raise ValueError(error_message)
        msg = p.Envelope.FromString(await self.reader.readexactly(n))
        if (
            msg.protocol_major,
            msg.protocol_minor,
            msg.worker_session_id,
            msg.executor_id,
        ) != (MAJOR, 0, self.session, self.executor) or not msg.correlation_id:
            error_message = "envelope"
            raise ValueError(error_message)
        return msg

    def _fail(self, error: BaseException) -> None:
        if self._fatal is None:
            self._fatal = error
            self._fatal_event.set()
            for entry in self._active.values():
                if not entry.ack_future.done():
                    entry.ack_future.set_exception(error)

    def _heartbeat_deadline(self, interval_s: float) -> float:
        now = asyncio.get_running_loop().time()
        deadline = now + max(_MIN_HEARTBEAT_S, interval_s)
        for entry in self._active.values():
            if entry.task is None or entry.task.done():
                continue
            if entry.cancel_deadline is not None:
                deadline = min(deadline, entry.cancel_deadline)
            elif entry.heartbeat_timeout_s > 0:
                deadline = min(
                    deadline,
                    now + max(_MIN_HEARTBEAT_S, entry.heartbeat_timeout_s / 3),
                    entry.last_progress + entry.heartbeat_timeout_s,
                )
        return deadline

    async def _wait_for_heartbeat(self, interval_s: float) -> None:
        deadline = None
        while True:
            self._heartbeat_changed.clear()
            if self._active:
                # Keep the next heartbeat on schedule even under steady dispatch.
                due = self._heartbeat_deadline(interval_s)
                deadline = due if deadline is None else min(deadline, due)
            else:
                deadline = None
            try:
                async with asyncio.timeout_at(deadline):
                    await self._heartbeat_changed.wait()
            except TimeoutError:
                return

    def _cancel_grace(self, timeout_s: float) -> float:
        if self._grace_s is not None:
            return self._grace_s
        return max(_CANCEL_GRACE_MIN_S, min(_CANCEL_GRACE_MAX_S, timeout_s))

    def _mark_timeout(self, entry: _ActiveTask) -> None:
        # Preserve single-slot crash semantics (attempt marked LOST).
        if self.slots == 1:
            os._exit(70)
        entry.timed_out = True
        entry.cancel.set()

    async def _heartbeat_loop(self, interval_s: float) -> None:
        while True:
            await self._wait_for_heartbeat(interval_s)
            if not self._active:
                continue
            now = asyncio.get_running_loop().time()
            reported: list[p.Token] = []
            active_tokens: list[p.Token] = []
            for entry in list(self._active.values()):
                active_tokens.append(entry.token)
                running = entry.task is not None and not entry.task.done()
                if entry.cancel_deadline is not None:
                    if running and now >= entry.cancel_deadline:
                        os._exit(70)
                    continue
                if entry.progress.is_set():
                    entry.progress.clear()
                    reported.append(entry.token)
                if running and entry.heartbeat_expired(now):
                    self._mark_timeout(entry)
                    if entry.task is not None:
                        entry.task.cancel()
                    entry.cancel_deadline = now + self._cancel_grace(
                        entry.heartbeat_timeout_s,
                    )
            self.sequence += 1
            corr = next(iter(self._active)) if len(self._active) == 1 else self.executor
            await self.send(
                corr,
                heartbeat=p.Heartbeat(
                    sequence=self.sequence,
                    free_slots=max(0, self.slots - len(active_tokens)),
                    active=active_tokens,
                    reported_by_handler=reported,
                ),
            )

    async def permit(
        self,
        pending: _Permits,
        token: p.Token,
        policy: str,
        key: str,
    ) -> None:
        if policy not in get_app().rates or not key:
            error_message = "unknown policy or empty key"
            raise ValueError(error_message)
        cid = str(uuid4())
        future: asyncio.Future[p.PermitReply] = (
            asyncio.get_running_loop().create_future()
        )
        pending[cid] = future
        self._permit_tokens[cid] = token
        try:
            await self.send(
                cid,
                permit_request=p.PermitRequest(token=token, policy=policy, key=key),
            )
            decision = await future
        except asyncio.CancelledError:
            future.cancel()
            await self.send(cid, permit_cancel=token)
            raise
        if not decision.HasField("granted"):
            error_message = "rate limit"
            raise TimeoutError(error_message)

    def _handle_permit_reply(self, message: p.Envelope, pending: _Permits) -> None:
        cid = message.correlation_id
        expected = self._permit_tokens.pop(cid, None)
        if expected is not None and message.permit_reply.token != expected:
            error_message = "invalid permit"
            raise ValueError(error_message)
        future = pending.pop(cid, None)
        if future is None:
            error_message = "invalid permit"
            raise ValueError(error_message)
        if not future.cancelled():
            future.set_result(message.permit_reply)

    async def acknowledgment(
        self,
        pending: _Permits,
        request: p.Envelope,
        token: p.Token,
        flag: asyncio.Event,
    ) -> p.Envelope:
        while True:
            message = await self.receive()
            if message.HasField("permit_reply"):
                if message.permit_reply.token != token:
                    error_message = "invalid permit"
                    raise ValueError(error_message)
                self._permit_tokens.pop(message.correlation_id, None)
                future = pending.pop(message.correlation_id)
                if not future.cancelled():
                    future.set_result(message.permit_reply)
                continue
            if not message.HasField("cancellation"):
                return message
            if (
                message.correlation_id != request.correlation_id
                or message.cancellation.token != token
            ):
                error_message = "invalid cancellation"
                raise ValueError(error_message)
            flag.set()

    def _resolve_task_target(
        self,
        pool: str,
        msg: p.Envelope,
        resources: object,
    ) -> tuple[p.Task, float, object]:
        allowed_pools = tuple(name for name in pool.split(",") if name)
        if msg.HasField("workflow_activation"):
            field_name = "workflow_activation"
            task = msg.workflow_activation.task
            budget_s = 0.0
        elif msg.HasField("activity_task"):
            field_name = "activity_task"
            task = msg.activity_task.task
            budget_s = msg.activity_task.heartbeat_timeout_ms / 1000
        else:
            error_message = "pool"
            raise ValueError(error_message)
        handler_pool = get_app().handlers[task.handler].definition["pool"]
        if handler_pool not in allowed_pools:
            error_message = "wrong pool"
            raise ValueError(error_message)
        expected_field = (
            "workflow_activation" if handler_pool == "workflow" else "activity_task"
        )
        if field_name != expected_field:
            error_message = "pool"
            raise ValueError(error_message)
        task_resources = (
            resources.get(handler_pool)
            if isinstance(resources, _PoolResources)
            else resources
        )
        return task, budget_s, task_resources

    def _spawn_task(self, pool: str, msg: p.Envelope, resources: object) -> None:
        if self._closing:
            error_message = "draining"
            raise ValueError(error_message)
        task, budget_s, task_resources = self._resolve_task_target(
            pool,
            msg,
            resources,
        )
        corr = msg.correlation_id
        if corr in self._active:
            error_message = "duplicate task"
            raise ValueError(error_message)
        if len(self._active) >= self.slots:
            error_message = "slot limit"
            raise ValueError(error_message)
        token = p.Token()
        token.CopyFrom(task.token)
        loop = asyncio.get_running_loop()
        entry = _ActiveTask(
            corr=corr,
            token=token,
            progress=asyncio.Event(),
            cancel=asyncio.Event(),
            heartbeat_timeout_s=budget_s,
            last_progress=loop.time(),
            ack_future=loop.create_future(),
        )
        if self._trim_handle is not None:
            self._trim_handle.cancel()
            self._trim_handle = None
        self._active[corr] = entry
        self._all_idle.clear()
        if len(self._active) == 1 or budget_s > 0:
            self._heartbeat_changed.set()

        async def run() -> ExecutorMessage:
            result = await execute(
                msg,
                task_resources,
                partial(entry.record_progress, loop),
                entry.cancel,
                partial(self.permit, self._pending_permits, entry.token),
            )
            # Blocking user code may finish before the monitor gets a turn.
            if not entry.timed_out and entry.heartbeat_expired(loop.time()):
                self._mark_timeout(entry)
            return result

        entry.task = asyncio.create_task(run())
        worker = asyncio.create_task(self._run_task(entry))
        self._workers.add(worker)
        worker.add_done_callback(self._workers.discard)

    async def _send_and_ack(
        self,
        entry: _ActiveTask,
        result: ExecutorMessage,
    ) -> None:
        for _ in range(_ACK_ATTEMPTS):
            await self.send(entry.corr, **result)
            try:
                ack = await asyncio.wait_for(
                    asyncio.shield(entry.ack_future),
                    _ACK_TIMEOUT_S,
                )
                break
            except TimeoutError:
                if entry.ack_future.done():
                    ack = entry.ack_future.result()
                    break
                entry.retried = True
        else:
            error_message = "ack"
            raise TimeoutError(error_message)
        if (
            ack.correlation_id != entry.corr
            or not ack.completion_ack.status
            or ack.completion_ack.token != entry.token
        ):
            error_message = "ack"
            raise ValueError(error_message)

    def _run_idle_trim(self) -> None:
        self._trim_handle = None
        if not self._active and self._malloc_trim is not None:
            gc.collect()
            self._malloc_trim(0)

    def _release_active(self, corr: str) -> _ActiveTask | None:
        entry = self._active.pop(corr, None)
        if entry is not None and not self._active:
            self._heartbeat_changed.set()
            self._all_idle.set()
            if self._malloc_trim is not None:
                if self._trim_handle is not None:
                    self._trim_handle.cancel()
                self._trim_handle = asyncio.get_running_loop().call_later(
                    _TRIM_DELAY_S,
                    self._run_idle_trim,
                )
        return entry

    async def _run_task(self, entry: _ActiveTask) -> None:
        try:
            result = await entry.completion()
            await self._send_and_ack(entry, result)
        except asyncio.CancelledError:
            raise
        except BaseException as error:  # noqa: BLE001 - Propagate fatal IPC errors.
            self._fail(error)
        finally:
            self._release_active(entry.corr)

    def _handle_completion_ack(self, msg: p.Envelope) -> None:
        entry = self._active.get(msg.correlation_id)
        # The original ACK and the reply to a retry can arrive back to back.
        # Retain only fixed-size fingerprints of validated ACKs for retried sends.
        if entry is None:
            now = asyncio.get_running_loop().time()
            digest = hashlib.sha256(msg.SerializeToString()).digest()
            if any(
                expires > now and accepted == digest
                for expires, accepted in self._retried_acks
            ):
                return
        if (
            entry is None
            or not msg.completion_ack.status
            or msg.completion_ack.token != entry.token
        ):
            error_message = "ack"
            raise ValueError(error_message)
        if entry.retried:
            expires = asyncio.get_running_loop().time() + _ACK_WINDOW_S
            self._retried_acks.append(
                (expires, hashlib.sha256(msg.SerializeToString()).digest()),
            )
        # Release the slot synchronously before reading the next frame
        # so an immediately re-dispatched task never races with cleanup.
        self._release_active(msg.correlation_id)
        if not entry.ack_future.done():
            entry.ack_future.set_result(msg)

    async def _reader_loop(self, pool: str, resources: object) -> None:
        while True:
            msg = await self.receive()
            if msg.HasField("permit_reply"):
                self._handle_permit_reply(msg, self._pending_permits)
            elif msg.HasField("cancellation"):
                entry = self._active.get(msg.correlation_id)
                if entry is None or msg.cancellation.token != entry.token:
                    error_message = "invalid cancellation"
                    raise ValueError(error_message)
                entry.cancel.set()
            elif msg.HasField("completion_ack"):
                self._handle_completion_ack(msg)
            elif msg.HasField("drain"):
                self._closing = True
                self._drain_corr = msg.correlation_id
                self._drain_event.set()
            elif msg.HasField("workflow_activation") or msg.HasField("activity_task"):
                self._spawn_task(pool, msg, resources)
            else:
                error_message = "unexpected message"
                raise ValueError(error_message)

    async def _wait_until_fatal_or(self, event: asyncio.Event) -> None:
        target = asyncio.create_task(event.wait())
        fatal = asyncio.create_task(self._fatal_event.wait())
        _, pending = await asyncio.wait(
            [target, fatal],
            return_when=asyncio.FIRST_COMPLETED,
        )
        for task in pending:
            task.cancel()
            with suppress(asyncio.CancelledError):
                await task
        if self._fatal is not None:
            raise self._fatal

    async def _stop_tasks(self, *tasks: asyncio.Task[None]) -> None:
        if self._trim_handle is not None:
            self._trim_handle.cancel()
            self._trim_handle = None
        for task in tasks:
            task.cancel()
            with suppress(asyncio.CancelledError):
                await task
        for worker in list(self._workers):
            if self._fatal is not None:
                worker.cancel()
            with suppress(asyncio.CancelledError):
                await worker
        for entry in list(self._active.values()):
            if entry.task is not None and not entry.task.done():
                entry.task.cancel()
                with suppress(asyncio.CancelledError):
                    await entry.task

    async def serve(
        self,
        pool: str,
        resources: object,
        interval_s: float = _DEFAULT_HEARTBEAT_S,
    ) -> str:
        """Process multiplexed tasks until drained or a fatal error occurs."""

        async def run_reader() -> None:
            try:
                await self._reader_loop(pool, resources)
            except asyncio.IncompleteReadError as error:
                if not (self._closing and self._all_idle.is_set()):
                    self._fail(error)
            except BaseException as error:  # noqa: BLE001
                self._fail(error)

        async def run_heartbeat() -> None:
            try:
                await self._heartbeat_loop(interval_s)
            except asyncio.CancelledError:
                raise
            except BaseException as error:  # noqa: BLE001
                self._fail(error)

        reader_task = asyncio.create_task(run_reader())
        heartbeat_task = asyncio.create_task(run_heartbeat())
        try:
            await self._wait_until_fatal_or(self._drain_event)
            await self._wait_until_fatal_or(self._all_idle)
            assert self._drain_corr is not None  # noqa: S101 - Set with _drain_event.
            return self._drain_corr
        finally:
            await self._stop_tasks(heartbeat_task, reader_task)


async def main(
    pool: str,
    session: str,
    executor: str,
    slots: str = "1",
) -> None:
    """Register the executor and process tasks until the worker drains it."""
    slot_count = int(slots)
    pools = tuple(name for name in pool.split(",") if name)
    if not pools or slot_count < 1:
        msg = "slots"
        raise ValueError(msg)
    if "isolated" in pools and (len(pools) > 1 or slot_count != 1):
        msg = "slots"
        raise ValueError(msg)
    diagnostics.start()
    reader, writer = await asyncio.open_unix_connection(sock=socket.socket(fileno=0))

    channel = _Channel(session, executor, reader, writer, slots=slot_count)
    correlation = str(uuid4())
    handlers = [
        p.Definition(
            kind=h.kind.upper(),
            name=h.name,
            input_schema_id=h.definition["input"],
            output_schema_id=h.definition["output"],
            registration_id=h.registration,
            signals=[
                p.SignalDescriptor(name=s, schema_id=s) for s in h.definition["signals"]
            ],
        )
        for h in get_app().handlers.values()
        if h.definition["pool"] in pools
    ]
    await channel.send(
        correlation,
        register_executor=p.RegisterExecutor(
            build_id=os.environ.get("QUEUECUMBER_BUILD", "001"),
            pool=pool,
            handlers=handlers,
            slots=slot_count,
        ),
    )
    # The registry stays live, but the wire definitions are only needed at startup.
    del handlers
    reg = await channel.receive()
    if reg.correlation_id != correlation or reg.registered.max_frame_bytes != MAX:
        msg = "handshake"
        raise ValueError(msg)
    interval_s = (
        reg.registered.heartbeat_interval_ms / 1000
        if reg.registered.heartbeat_interval_ms
        else _DEFAULT_HEARTBEAT_S
    )
    if "blocking_io" in pools or "isolated" in pools:
        from concurrent.futures import ThreadPoolExecutor  # noqa: PLC0415

        asyncio.get_running_loop().set_default_executor(
            ThreadPoolExecutor(max_workers=slot_count),
        )

    async with AsyncExitStack() as stack:
        pool_resources = _PoolResources()
        for name in sorted(pools):
            if name != "workflow":
                pool_resources[name] = await stack.enter_async_context(
                    get_app().resources(name),
                )
        await channel.send(correlation, ready=p.Ready(slots=slot_count))
        drain_corr = await channel.serve(pool, pool_resources, interval_s)
    await channel.send(drain_corr, drained=p.Drained())
    writer.close()
    await writer.wait_closed()


if __name__ == "__main__":
    asyncio.run(main(*sys.argv[1:]))
