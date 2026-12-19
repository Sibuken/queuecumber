import asyncio
import json
import socket
import sys
from contextlib import AsyncExitStack
from uuid import uuid4

from . import ActivityContext, EffectAbsent, TemporaryFailure, activate, encode
from . import executor_pb2 as p
from examples.snapshot import app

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
            if c.HasField("sleep"):
                event.update(kind="sleep", duration_ms=c.sleep.delay_ms)
            else:
                inv = c.schedule_activity
                h = app.handlers[inv.handler]
                if inv.registration_id != h.registration or inv.queue != "default":
                    raise ValueError("registration")
                event.update(
                    handler=h.name, input=decode(inv.input, h.definition["input"])
                )
                outputs[e.step_id] = h.definition["output"]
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
        ):
            raise ValueError("event")
        events.append(event)
    return events


async def execute(env: p.Envelope, resources):
    workflow = env.HasField("workflow_activation")
    request = env.workflow_activation if workflow else env.activity_task
    task = request.task
    t = task.token
    h = app.handlers[task.handler]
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
        if "success" in out:
            res.success.CopyFrom(payload(h.definition["output"], out["success"]))
        elif "failure" in out:
            res.failure.code = out["failure"]
        elif "divergence" in out:
            res.non_deterministic.CopyFrom(p.Divergence(**out["divergence"]))
        else:
            res.waiting.SetInParent()
            if cmd := out.get("command"):
                c = res.commands.add(step_id=cmd["step_id"])
                if "duration_ms" in cmd:
                    c.sleep.delay_ms = cmd["duration_ms"]
                else:
                    target = app.handlers[cmd["handler"]]
                    c.schedule_activity.CopyFrom(
                        p.Invocation(
                            handler=target.name,
                            registration_id=target.registration,
                            queue="default",
                            input=payload(target.definition["input"], cmd["input"]),
                        )
                    )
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
    )
    try:
        value = await h.invoke(ctx, data)
        result.success.CopyFrom(payload(h.definition["output"], value))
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

    correlation = str(uuid4())
    handlers = [
        p.Definition(
            kind=h.kind.upper(),
            name=h.name,
            input_schema_id=h.definition["input"],
            output_schema_id=h.definition["output"],
            registration_id=h.registration,
        )
        for h in app.handlers.values()
        if h.definition["pool"] == pool
    ]
    await send(
        correlation,
        register_executor=p.RegisterExecutor(
            build_id="001", pool=pool, handlers=handlers, slots=1
        ),
    )
    reg = await receive()
    if reg.correlation_id != correlation or reg.registered.max_frame_bytes != MAX:
        raise ValueError("handshake")
    async with AsyncExitStack() as stack:
        resources = (
            await stack.enter_async_context(app.hooks[pool]())
            if pool in app.hooks
            else None
        )
        await send(correlation, ready=p.Ready(slots=1))
        while True:
            msg = await receive()
            if msg.HasField("drain"):
                break
            field = "workflow_activation" if pool == "workflow" else "activity_task"
            if not msg.HasField(field):
                raise ValueError("pool")
            result = await execute(msg, resources)
            for _ in range(3):
                await send(msg.correlation_id, **result)
                try:
                    ack = await asyncio.wait_for(receive(), 10)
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
