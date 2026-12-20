# SPDX-FileCopyrightText: Queuecumber contributors

"""Run Python handlers over the worker protocol."""

import asyncio
import json
import os
import socket
import sys
import time
from concurrent.futures import ThreadPoolExecutor
from dataclasses import dataclass
from functools import partial
from typing import TYPE_CHECKING, TypedDict, Unpack
from uuid import uuid4

from . import (
    ActivityContext,
    ActivityError,
    EffectAbsent,
    TemporaryFailure,
    activate,
    diagnostics,
    encode,
)
from . import executor_pb2 as p
from .registry import get_app
from .settings import application_settings

if TYPE_CHECKING:
    from collections.abc import Awaitable, Callable

    from .workflow import Handler

MAX = 8 << 20


class ExecutorMessage(TypedDict, total=False):
    """Specify the outbound variants of the executor envelope."""

    register_executor: p.RegisterExecutor
    ready: p.Ready
    workflow_completion: p.WorkflowCompletion
    activity_completion: p.ActivityCompletion
    heartbeat: p.Heartbeat
    permit_request: p.PermitRequest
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


def invocation(cmd: dict) -> p.Invocation:
    """Encode a child workflow invocation."""
    target = get_app().handlers[cmd["handler"]]
    return p.Invocation(
        handler=target.name,
        registration_id=target.registration,
        queue=target.definition.get("queue", "default"),
        input=payload(target.definition["input"], cmd["input"]),
    )


def _write_signal(c: p.WorkflowCommand, cmd: dict) -> None:
    c.wait_signal.signal.CopyFrom(
        p.SignalDescriptor(name=cmd["schema"], schema_id=cmd["schema"]),
    )
    if cmd["timeout_ms"] is None:
        c.wait_signal.unbounded.SetInParent()
    else:
        c.wait_signal.timeout_ms = cmd["timeout_ms"]


def write_command(cmd: dict) -> p.WorkflowCommand:
    """Translate a workflow decision to its protocol command."""
    c = p.WorkflowCommand(step_id=cmd["step_id"])
    match cmd.get("kind"):
        case "sleep":
            c.sleep.delay_ms = cmd["duration_ms"]
        case "read_clock":
            c.read_clock.SetInParent()
        case "compensate":
            c.compensate.SetInParent()
        case "start_child":
            c.start_child.CopyFrom(invocation(cmd))
        case "wait_child":
            c.wait_child.start_step_id = cmd["start"]
        case "wait_signal":
            _write_signal(c, cmd)
        case "gather":
            c.gather.concurrency = cmd["concurrency"]
            for b in cmd["branches"]:
                c.gather.branches.add(step_id=b["step_id"], child=invocation(b))
        case "defer_compensation":
            c.defer_compensation.activity.CopyFrom(invocation(cmd))
            c.defer_compensation.on_failure = (
                p.Compensation.STOP
                if cmd["on_failure"] == "STOP"
                else p.Compensation.CONTINUE
            )
        case _:
            c.schedule_activity.CopyFrom(invocation(cmd))
    return c


def read_invocation(inv: p.Invocation) -> dict:
    """Recover a child invocation from the wire representation."""
    if inv.queue != get_app().handlers[inv.handler].definition.get("queue", "default"):
        msg = "queue"
        raise ValueError(msg)
    return {
        "handler": inv.handler,
        "registration": inv.registration_id,
        "input": decode(inv.input, inv.input.schema_id),
    }


def read_command(c: p.WorkflowCommand) -> dict:
    """Decode a recorded command for replay."""
    kind = c.WhichOneof("operation")
    result: dict
    match kind:
        case "sleep":
            result = {"kind": kind, "duration_ms": c.sleep.delay_ms}
        case "read_clock" | "compensate":
            result = {"kind": kind}
        case "start_child":
            result = dict(kind=kind, **read_invocation(c.start_child))
        case "wait_child":
            result = {"kind": kind, "start": c.wait_child.start_step_id}
        case "wait_signal":
            w = c.wait_signal
            result = {
                "kind": kind,
                "schema": w.signal.schema_id,
                "timeout_ms": w.timeout_ms if w.HasField("timeout_ms") else None,
            }
        case "gather":
            result = {
                "kind": kind,
                "concurrency": c.gather.concurrency,
                "branches": [
                    dict(step_id=b.step_id, **read_invocation(b.child))
                    for b in c.gather.branches
                ],
            }
        case "defer_compensation":
            d = c.defer_compensation
            result = dict(
                kind=kind,
                on_failure=p.Compensation.OnFailure.Name(d.on_failure),
                **read_invocation(d.activity),
            )
        case "schedule_activity":
            result = read_invocation(c.schedule_activity)
        case _:
            msg = "operation"
            raise ValueError(msg)
    return result


def _record(event: dict, e: p.HistoryEvent, outputs: dict[str, str]) -> None:
    c = e.recorded
    if c.step_id != e.step_id:
        msg = "step"
        raise ValueError(msg)
    event.update(read_command(c))
    if "handler" in event:
        outputs[e.step_id] = get_app().handlers[event["handler"]].definition["output"]


def history(activation: p.WorkflowActivation) -> list[dict]:
    """Reconstruct the ordered events of one workflow activation."""
    if activation.more_pages or len(activation.history) != activation.base_revision:
        msg = "incomplete"
        raise ValueError(msg)
    events = []
    outputs = {}
    for i, e in enumerate(activation.history, 1):
        if e.seq != i:
            msg = "sequence"
            raise ValueError(msg)
        event: dict = {"event": e.kind, "step_id": e.step_id}
        if e.kind == "CommandRecorded":
            _record(event, e, outputs)
        elif e.kind == "ChildStarted":
            event["value"] = e.child_run_id
        elif e.kind in (
            "ClockRead",
            "SignalConsumed",
            "GatherCompleted",
            "ChildResult",
            "Compensated",
        ):
            event["value"] = decode(e.value, "answer.v1")
        elif e.kind == "ActivitySucceeded":
            event["value"] = decode(e.value, outputs[e.step_id])
        elif e.kind == "ActivityFailed":
            event["value"] = e.failure.code
        elif e.kind not in (
            "WorkflowStarted",
            "TimerFired",
            "RetryScheduled",
            "NeedsReview",
            "Resolved",
            "Wake",
            "SignalReceived",
            "CompensationStopped",
            "CompensationResumed",
            "ChildSucceeded",
            "ChildFailed",
            "SignalTimedOut",
        ):
            msg = "event"
            raise ValueError(msg)
        events.append(event)
    return events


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
    res.commands.extend(write_command(d) for d in out.get("deferred", []))
    if "success" in out:
        res.success.CopyFrom(payload(h.definition["output"], out["success"]))
    elif "failure" in out:
        res.failure.code = out["failure"]
    elif "divergence" in out:
        res.non_deterministic.CopyFrom(p.Divergence(**out["divergence"]))
    else:
        res.waiting.SetInParent()
        if cmd := out.get("command"):
            res.commands.append(write_command(cmd))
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
class _Channel:
    session: str
    executor: str
    reader: asyncio.StreamReader
    writer: asyncio.StreamWriter
    sequence: int = 0

    async def send(self, corr: str, **body: Unpack[ExecutorMessage]) -> None:
        b = p.Envelope(
            protocol_major=1,
            worker_session_id=self.session,
            executor_id=self.executor,
            correlation_id=corr,
            **body,
        ).SerializeToString()
        if not 0 < len(b) <= MAX:
            error_message = "size"
            raise ValueError(error_message)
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
        ) != (1, 0, self.session, self.executor) or not msg.correlation_id:
            error_message = "envelope"
            raise ValueError(error_message)
        return msg

    async def monitor(
        self,
        msg: p.Envelope,
        token: p.Token,
        progress: asyncio.Event,
        running: asyncio.Task,
    ) -> None:
        last = time.monotonic()
        budget = msg.activity_task.heartbeat_timeout_ms / 1000
        while not running.done():
            done, _ = await asyncio.wait(
                [running],
                timeout=min(0.25, budget / 3) if budget else 0.25,
            )
            if not done:
                reported = progress.is_set()
                if reported:
                    progress.clear()
                    last = time.monotonic()
                if budget and time.monotonic() - last >= budget:
                    os._exit(70)
                self.sequence += 1
                await self.send(
                    msg.correlation_id,
                    heartbeat=p.Heartbeat(
                        sequence=self.sequence,
                        active=[token],
                        reported_by_handler=[token] if reported else [],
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
        while True:
            future: asyncio.Future[p.PermitReply] = (
                asyncio.get_running_loop().create_future()
            )
            pending[cid] = future
            await self.send(
                cid,
                permit_request=p.PermitRequest(
                    token=token,
                    policy=policy,
                    key=key,
                ),
            )
            decision = await future
            if decision.HasField("granted"):
                return
            if not decision.denied.retryable:
                error_message = "rate limit"
                raise TimeoutError(error_message)
            await asyncio.sleep(min(1, int(decision.denied.message) / 1000))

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
                pending.pop(message.correlation_id).set_result(
                    message.permit_reply,
                )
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

    async def process(self, pool: str, msg: p.Envelope, resources: object) -> None:
        field = "workflow_activation" if pool == "workflow" else "activity_task"
        if not msg.HasField(field):
            error_message = "pool"
            raise ValueError(error_message)
        task = getattr(msg, field).task
        if get_app().handlers[task.handler].definition["pool"] != pool:
            error_message = "wrong pool"
            raise ValueError(error_message)
        progress = asyncio.Event()
        cancel = asyncio.Event()
        pending: _Permits = {}

        incoming = asyncio.create_task(
            self.acknowledgment(pending, msg, task.token, cancel),
        )
        loop = asyncio.get_running_loop()

        def report_progress() -> None:
            loop.call_soon_threadsafe(progress.set)

        running = asyncio.create_task(
            execute(
                msg,
                resources,
                report_progress,
                cancel,
                partial(self.permit, pending, task.token),
            ),
        )
        await self.monitor(msg, task.token, progress, running)
        result = running.result()
        for _ in range(3):
            await self.send(msg.correlation_id, **result)
            try:
                ack = await asyncio.wait_for(asyncio.shield(incoming), 10)
                break
            except TimeoutError:
                continue
        else:
            error_message = "ack"
            raise TimeoutError(error_message)
        if (
            ack.correlation_id != msg.correlation_id
            or not ack.completion_ack.status
            or ack.completion_ack.token != getattr(msg, field).task.token
        ):
            error_message = "ack"
            raise ValueError(error_message)


async def main(pool: str, session: str, executor: str) -> None:
    """Register the executor and process tasks until the worker drains it."""
    diagnostics.start()
    reader, writer = await asyncio.open_unix_connection(sock=socket.socket(fileno=0))

    channel = _Channel(session, executor, reader, writer)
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
        if h.definition["pool"] == pool
    ]
    await channel.send(
        correlation,
        register_executor=p.RegisterExecutor(
            build_id=application_settings().build,
            pool=pool,
            handlers=handlers,
            slots=1,
        ),
    )
    reg = await channel.receive()
    if reg.correlation_id != correlation or reg.registered.max_frame_bytes != MAX:
        msg = "handshake"
        raise ValueError(msg)
    if pool in ("blocking_io", "isolated"):
        asyncio.get_running_loop().set_default_executor(
            ThreadPoolExecutor(max_workers=1),
        )

    async with get_app().resources(pool) as resources:
        await channel.send(correlation, ready=p.Ready(slots=1))
        while True:
            msg = await channel.receive()
            if msg.HasField("drain"):
                break
            await channel.process(pool, msg, resources)
    await channel.send(msg.correlation_id, drained=p.Drained())
    writer.close()
    await writer.wait_closed()


if __name__ == "__main__":
    asyncio.run(main(*sys.argv[1:]))
