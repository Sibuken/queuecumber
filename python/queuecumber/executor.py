import asyncio
import json
import os
import socket
import sys
import time
from concurrent.futures import ThreadPoolExecutor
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

MAX = 8 << 20


def payload(schema: str, value) -> p.Payload:
    return p.Payload(codec="json", schema_id=schema, inline_data=encode(value))


def decode(data: p.Payload, schema: str):
    if (
        data.codec != "json"
        or data.schema_id != schema
        or data.WhichOneof("data") != "inline_data"
    ):
        raise ValueError("payload")
    return json.loads(data.inline_data)


def invocation(cmd: dict) -> p.Invocation:
    target = get_app().handlers[cmd["handler"]]
    return p.Invocation(
        handler=target.name,
        registration_id=target.registration,
        queue=target.definition.get("queue", "default"),
        input=payload(target.definition["input"], cmd["input"]),
    )


def write_command(cmd: dict) -> p.WorkflowCommand:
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
            c.wait_signal.signal.CopyFrom(
                p.SignalDescriptor(name=cmd["schema"], schema_id=cmd["schema"])
            )
            if cmd["timeout_ms"] is None:
                c.wait_signal.unbounded.SetInParent()
            else:
                c.wait_signal.timeout_ms = cmd["timeout_ms"]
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
    if inv.queue != get_app().handlers[inv.handler].definition.get("queue", "default"):
        raise ValueError("queue")
    return dict(
        handler=inv.handler,
        registration=inv.registration_id,
        input=decode(inv.input, inv.input.schema_id),
    )


def read_command(c: p.WorkflowCommand) -> dict:
    kind = c.WhichOneof("operation")
    match kind:
        case "sleep":
            return dict(kind=kind, duration_ms=c.sleep.delay_ms)
        case "read_clock" | "compensate":
            return dict(kind=kind)
        case "start_child":
            return dict(kind=kind, **read_invocation(c.start_child))
        case "wait_child":
            return dict(kind=kind, start=c.wait_child.start_step_id)
        case "wait_signal":
            w = c.wait_signal
            return dict(
                kind=kind,
                schema=w.signal.schema_id,
                timeout_ms=w.timeout_ms if w.HasField("timeout_ms") else None,
            )
        case "gather":
            return dict(
                kind=kind,
                concurrency=c.gather.concurrency,
                branches=[
                    dict(step_id=b.step_id, **read_invocation(b.child))
                    for b in c.gather.branches
                ],
            )
        case "defer_compensation":
            d = c.defer_compensation
            return dict(
                kind=kind,
                on_failure=p.Compensation.OnFailure.Name(d.on_failure),
                **read_invocation(d.activity),
            )
        case "schedule_activity":
            return read_invocation(c.schedule_activity)
        case _:
            raise ValueError("operation")


def history(activation: p.WorkflowActivation) -> list[dict]:
    if activation.more_pages or len(activation.history) != activation.base_revision:
        raise ValueError("incomplete")
    events = []
    outputs = {}
    for i, e in enumerate(activation.history, 1):
        if e.seq != i:
            raise ValueError("sequence")
        event: dict = {"event": e.kind, "step_id": e.step_id}
        if e.kind == "CommandRecorded":
            c = e.recorded
            if c.step_id != e.step_id:
                raise ValueError("step")
            event.update(read_command(c))
            if "handler" in event:
                outputs[e.step_id] = (
                    get_app().handlers[event["handler"]].definition["output"]
                )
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
            raise ValueError("event")
        events.append(event)
    return events


async def execute(env: p.Envelope, resources, progress=None, cancel=None, permit=None):
    workflow = env.HasField("workflow_activation")
    request = env.workflow_activation if workflow else env.activity_task
    task = request.task
    t = task.token
    with diagnostics.context(
        t.run_id,
        t.attempt_id,
        task.handler,
        t.step_id,
        env.activity_task.attempt_number if not workflow else 1,
        task.traceparent.split("-")[1] if task.traceparent else "",
    ):
        diagnostics.log("Started")
        reply = await invoke(env, resources, progress, cancel, permit)
        diagnostics.log("Finished")
        return reply


async def invoke(env: p.Envelope, resources, progress, cancel, permit):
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
        raise ValueError("task")
    data = decode(task.input, h.definition["input"])
    if workflow:
        if h.kind != "workflow":
            raise ValueError("pool")
        out = await activate(h, data, history(env.workflow_activation), t.run_id)
        res = p.WorkflowCompletion(
            token=t, base_revision=env.workflow_activation.base_revision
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
    if h.kind != ("reconcile" if env.activity_task.reconcile else "activity"):
        raise ValueError("handler")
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
    except Exception:
        result.unknown.code = "UNKNOWN"
    return {"activity_completion": result}


async def main(pool: str, session: str, executor: str) -> None:
    diagnostics.start()
    reader, writer = await asyncio.open_unix_connection(sock=socket.socket(fileno=0))

    async def send(corr: str, **body) -> None:
        b = p.Envelope(
            protocol_major=1,
            worker_session_id=session,
            executor_id=executor,
            correlation_id=corr,
            **body,
        ).SerializeToString()
        if not 0 < len(b) <= MAX:
            raise ValueError("size")
        writer.write(len(b).to_bytes(4, "big") + b)
        await writer.drain()

    async def receive() -> p.Envelope:
        n = int.from_bytes(await reader.readexactly(4), "big")
        if not 0 < n <= MAX:
            raise ValueError("size")
        msg = p.Envelope.FromString(await reader.readexactly(n))
        if (
            msg.protocol_major,
            msg.protocol_minor,
            msg.worker_session_id,
            msg.executor_id,
        ) != (1, 0, session, executor) or not msg.correlation_id:
            raise ValueError("envelope")
        return msg

    sequence = 0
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
    await send(
        correlation,
        register_executor=p.RegisterExecutor(
            build_id=application_settings().build,
            pool=pool,
            handlers=handlers,
            slots=1,
        ),
    )
    reg = await receive()
    if reg.correlation_id != correlation or reg.registered.max_frame_bytes != MAX:
        raise ValueError("handshake")
    if pool in ("blocking_io", "isolated"):
        asyncio.get_running_loop().set_default_executor(
            ThreadPoolExecutor(max_workers=1)
        )
    async with get_app().resources(pool) as resources:
        await send(correlation, ready=p.Ready(slots=1))
        while True:
            msg = await receive()
            if msg.HasField("drain"):
                break
            field = "workflow_activation" if pool == "workflow" else "activity_task"
            if not msg.HasField(field):
                raise ValueError("pool")
            task = getattr(msg, field).task
            if get_app().handlers[task.handler].definition["pool"] != pool:
                raise ValueError("wrong pool")
            progress = asyncio.Event()
            cancel = asyncio.Event()
            pending: dict[str, asyncio.Future[p.PermitReply]] = {}

            async def permit(policy: str, key: str) -> None:
                if policy not in get_app().rates or not key:
                    raise ValueError("unknown policy or empty key")
                cid = str(uuid4())
                while True:
                    future: asyncio.Future[p.PermitReply] = (
                        asyncio.get_running_loop().create_future()
                    )
                    pending[cid] = future
                    await send(
                        cid,
                        permit_request=p.PermitRequest(
                            token=task.token, policy=policy, key=key
                        ),
                    )
                    decision = await future
                    if decision.HasField("granted"):
                        return
                    if not decision.denied.retryable:
                        raise TimeoutError("rate limit")
                    await asyncio.sleep(min(1, int(decision.denied.message) / 1000))

            async def acknowledgment(
                request: p.Envelope, token: p.Token, flag: asyncio.Event
            ) -> p.Envelope:
                while True:
                    message = await receive()
                    if message.HasField("permit_reply"):
                        if message.permit_reply.token != token:
                            raise ValueError("invalid permit")
                        pending.pop(message.correlation_id).set_result(
                            message.permit_reply
                        )
                        continue
                    if not message.HasField("cancellation"):
                        return message
                    if (
                        message.correlation_id != request.correlation_id
                        or message.cancellation.token != token
                    ):
                        raise ValueError("invalid cancellation")
                    flag.set()

            incoming = asyncio.create_task(acknowledgment(msg, task.token, cancel))
            loop = asyncio.get_running_loop()
            running = asyncio.create_task(
                execute(
                    msg,
                    resources,
                    lambda: loop.call_soon_threadsafe(progress.set),
                    cancel,
                    permit,
                )
            )
            last = time.monotonic()
            budget = msg.activity_task.heartbeat_timeout_ms / 1000
            while not running.done():
                done, _ = await asyncio.wait(
                    [running], timeout=min(0.25, budget / 3) if budget else 0.25
                )
                if not done:
                    reported = progress.is_set()
                    if reported:
                        progress.clear()
                        last = time.monotonic()
                    if budget and time.monotonic() - last >= budget:
                        os._exit(70)
                    sequence += 1
                    await send(
                        msg.correlation_id,
                        heartbeat=p.Heartbeat(
                            sequence=sequence,
                            active=[task.token],
                            reported_by_handler=[task.token] if reported else [],
                        ),
                    )
            result = running.result()
            for _ in range(3):
                await send(msg.correlation_id, **result)
                try:
                    ack = await asyncio.wait_for(asyncio.shield(incoming), 10)
                    break
                except TimeoutError:
                    continue
            else:
                raise TimeoutError("ack")
            if (
                ack.correlation_id != msg.correlation_id
                or not ack.completion_ack.status
                or ack.completion_ack.token != getattr(msg, field).task.token
            ):
                raise ValueError("ack")
    await send(msg.correlation_id, drained=p.Drained())
    writer.close()
    await writer.wait_closed()


if __name__ == "__main__":
    asyncio.run(main(*sys.argv[1:]))
