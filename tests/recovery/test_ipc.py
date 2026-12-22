# SPDX-FileCopyrightText: Queuecumber contributors

"""Exercise framing and registration across the Rust and Python processes."""

import asyncio
import json
import subprocess
from unittest.mock import AsyncMock, Mock
from uuid import uuid4

import pytest

from examples.scheduler import app as scheduler
from examples.snapshot import app
from queuecumber._runtime import executor
from queuecumber._runtime import executor_pb2 as pb
from queuecumber._runtime.executor import _Channel, history


def frame(raw: bytes) -> bytes:
    """Prefix the serialized envelope with its length."""
    return len(raw).to_bytes(4, "big") + raw


def probe(data: bytes) -> subprocess.CompletedProcess:
    """Send a frame to the protocol checker."""
    return subprocess.run(
        ["queuecumber", "codec"],
        check=False,
        input=data,
        capture_output=True,
        timeout=3,
    )


def test_ac106() -> None:
    msg = pb.Envelope(
        protocol_major=2,
        executor_id=str(uuid4()),
        worker_session_id=str(uuid4()),
        correlation_id=str(uuid4()),
        ready=pb.Ready(slots=1),
    )
    raw = frame(msg.SerializeToString() + b"\x80\x06\x01")
    with subprocess.Popen(
        ["queuecumber", "codec"],
        stdin=subprocess.PIPE,
        stdout=subprocess.PIPE,
    ) as p:
        for b in raw:
            p.stdin.write(bytes([b]))
            p.stdin.flush()
        out = p.communicate(timeout=3)[0]
    assert int.from_bytes(out[:4], "big") == len(out) - 4
    assert pb.Envelope.FromString(out[4:]) == msg
    msg.protocol_major = 1
    for bad in (
        frame(msg.SerializeToString()),
        raw[:-1],
        bytes(4),
        (8388609).to_bytes(4, "big"),
    ):
        assert probe(bad).returncode != 0


def test_ac106_ac107_processes() -> None:
    catalog = {k: v.definition for k, v in app.handlers.items()}
    result = subprocess.run(
        ["queuecumber", "probe"],
        check=False,
        input=json.dumps(catalog),
        text=True,
        capture_output=True,
        timeout=10,
    )
    assert result.returncode == 0, result.stderr
    assert json.loads(result.stdout)["command"]["handler"] == "cloud.create_snapshot.v1"


def test_ac106_process_rejects_bad_registration() -> None:
    catalog = {k: v.definition.copy() for k, v in app.handlers.items()}
    catalog["cloud.prepare_snapshot.v1"]["registration"] = "unpublished"
    p = subprocess.run(
        ["queuecumber", "probe"],
        check=False,
        input=json.dumps(catalog),
        text=True,
        capture_output=True,
        timeout=10,
    )
    assert p.returncode != 0
    assert not p.stdout


@pytest.mark.parametrize(("base", "more"), [(1, True), (2, False)])
def test_ac106_rejects_partial_replay(base: int, *, more: bool) -> None:
    activation = pb.WorkflowActivation(
        base_revision=base,
        more_pages=more,
        replay_json=b'{"revision":1,"commands":[],"answers":{}}',
    )
    with pytest.raises(ValueError, match="incomplete"):
        history(activation)


async def test_ac404_cancel_one_permit_and_accept_late_reply(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setattr(executor, "get_app", lambda: scheduler)
    writer = Mock(spec=asyncio.StreamWriter)
    writer.drain = AsyncMock()
    reader = asyncio.StreamReader()
    channel = _Channel("session", "executor", reader, writer)
    token = pb.Token(attempt_id="active")
    pending = {}
    first = asyncio.create_task(channel.permit(pending, token, "nova", "first"))
    second = asyncio.create_task(channel.permit(pending, token, "nova", "second"))
    await asyncio.sleep(0)
    first.cancel()
    with pytest.raises(asyncio.CancelledError):
        await first
    request, other, cancel = [
        pb.Envelope.FromString(call.args[0][4:]) for call in writer.write.call_args_list
    ]
    assert request.correlation_id == cancel.correlation_id != other.correlation_id
    assert cancel.permit_cancel == token
    assert not second.done()
    for msg in (request, other):
        msg.permit_reply.CopyFrom(pb.PermitReply(token=token, granted=pb.Empty()))
        reader.feed_data(frame(msg.SerializeToString()))
    other.completion_ack.CopyFrom(pb.CompletionAck(token=token, status=1))
    reader.feed_data(frame(other.SerializeToString()))
    reader.feed_eof()
    ack = await channel.acknowledgment(pending, request, token, asyncio.Event())
    assert ack.HasField("completion_ack")
    await asyncio.wait_for(second, 1)
    assert not pending


def test_zero_dep_protobuf_codec_roundtrip_and_no_google_import() -> None:
    check = subprocess.run(
        [
            "python",
            "-c",
            (
                "import sys; sys.path.insert(0, 'python'); "
                "import queuecumber._runtime.executor; "
                "assert 'google.protobuf' not in sys.modules"
            ),
        ],
        check=False,
        capture_output=True,
        text=True,
        timeout=5,
    )
    assert check.returncode == 0, check.stderr

    tok = pb.Token(attempt_id="att-1", epoch=7, step_id="")
    reg = pb.Envelope(
        protocol_major=2,
        worker_session_id="00000000-0000-4000-8000-000000000001",
        executor_id="00000000-0000-4000-8000-000000000002",
        correlation_id="00000000-0000-4000-8000-000000000003",
        register_executor=pb.RegisterExecutor(
            build_id="001",
            pool="workflow",
            slots=4,
            handlers=[
                pb.Definition(
                    kind="WORKFLOW",
                    name="wf.one",
                    input_schema_id="str",
                    output_schema_id="str",
                    registration_id="reg-1",
                    signals=[pb.SignalDescriptor(name="sig", schema_id="str")],
                ),
            ],
        ),
    )
    reg_rt = pb.Envelope.FromString(reg.SerializeToString())
    assert reg_rt == reg
    assert reg_rt.register_executor.handlers[0].kind == pb.Definition.WORKFLOW

    # Empty waiting message + empty inline_data oneof + negative int64.
    wf = pb.WorkflowCompletion(token=tok, base_revision=3)
    wf.waiting.SetInParent()
    assert wf.WhichOneof("outcome") == "waiting"
    wf_rt = pb.WorkflowCompletion.FromString(wf.SerializeToString())
    assert wf_rt.HasField("waiting")
    assert wf_rt.WhichOneof("outcome") == "waiting"

    empty_payload = pb.Payload(codec="json", schema_id="bytes", inline_data=b"")
    ep_rt = pb.Payload.FromString(empty_payload.SerializeToString())
    assert ep_rt.WhichOneof("data") == "inline_data"
    assert ep_rt.inline_data == b""

    task_env = pb.Envelope(
        protocol_major=2,
        worker_session_id="00000000-0000-4000-8000-000000000001",
        executor_id="00000000-0000-4000-8000-000000000002",
        correlation_id="00000000-0000-4000-8000-000000000003",
        activity_task=pb.ActivityTask(
            task=pb.Task(
                token=tok,
                handler="h",
                input=empty_payload,
                deadline_unix_ms=-12345,
            ),
        ),
    )
    task_rt = pb.Envelope.FromString(task_env.SerializeToString())
    assert task_rt.activity_task.task.deadline_unix_ms == -12345

    # Oneof switching via CopyFrom clears previous branch.
    switched = pb.WorkflowCompletion(token=tok)
    switched.waiting.SetInParent()
    switched.success.CopyFrom(
        pb.Payload(codec="json", schema_id="str", inline_data=b'"ok"'),
    )
    assert not switched.HasField("waiting")
    assert switched.HasField("success")
    assert switched.WhichOneof("outcome") == "success"
    sw_rt = pb.WorkflowCompletion.FromString(switched.SerializeToString())
    assert sw_rt.WhichOneof("outcome") == "success"
    assert sw_rt.success.inline_data == b'"ok"'
