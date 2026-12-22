# SPDX-FileCopyrightText: Queuecumber contributors

"""Check local IPC against the reference implementation and enforce decode bounds."""

import asyncio
import gc
import shutil
import subprocess
import sys
import weakref
from pathlib import Path
from unittest.mock import Mock

import pytest
from google.protobuf import descriptor_pb2, descriptor_pool, message_factory

from queuecumber._runtime import executor
from queuecumber._runtime import executor_pb2 as pb
from queuecumber._runtime.executor import _Channel


def test_reference_wire_format(tmp_path: Path) -> None:
    descriptor = tmp_path / "executor.pb"
    protoc = shutil.which(
        "protoc",
        path=str(Path(sys.executable).parent),
    ) or shutil.which("protoc")
    assert protoc
    subprocess.run(  # noqa: S603 - Local schema and installed compiler.
        [
            protoc,
            "-I",
            "contracts",
            f"--descriptor_set_out={descriptor}",
            "executor.proto",
        ],
        check=True,
    )
    schema = descriptor_pb2.FileDescriptorSet.FromString(descriptor.read_bytes()).file[
        0
    ]
    pool = descriptor_pool.DescriptorPool()
    pool.Add(schema)
    for message in schema.message_type:
        descriptor_type = pool.FindMessageTypeByName(f"{schema.package}.{message.name}")
        reference = message_factory.GetMessageClass(descriptor_type)
        local = getattr(pb, message.name)
        for field in descriptor_type.fields:
            # Exercise each oneof arm independently, including empty messages.
            instance = reference()
            if field.message_type:
                child = getattr(instance, field.name)
                if field.is_repeated:
                    child = child.add()
                child.SetInParent()
            else:
                value = {
                    field.TYPE_BOOL: True,
                    field.TYPE_BYTES: b"\x00\xff",
                    field.TYPE_STRING: "data-\u03c0",
                    field.TYPE_UINT32: (1 << 32) - 1,
                    field.TYPE_UINT64: (1 << 64) - 1,
                    field.TYPE_INT64: -(1 << 63),
                    field.TYPE_ENUM: -1,
                }[field.type]
                if field.is_repeated:
                    getattr(instance, field.name).extend([value, value])
                else:
                    setattr(instance, field.name, value)
            wire = instance.SerializeToString()
            decoded = local.FromString(wire)
            assert decoded.SerializeToString() == wire, field.full_name
            assert reference.FromString(decoded.SerializeToString()) == instance

    envelope = message_factory.GetMessageClass(
        pool.FindMessageTypeByName(f"{schema.package}.Envelope"),
    )
    first = pb.Envelope(
        workflow_activation=pb.WorkflowActivation(task=pb.Task(handler="demo")),
    )
    second = pb.Envelope(workflow_activation=pb.WorkflowActivation(base_revision=3))
    wire = first.SerializeToString() + second.SerializeToString()
    # Singular messages merge, oneof branches replace, unknown fields are skipped.
    for data in (wire, wire + pb.Envelope(ready=pb.Ready(slots=1)).SerializeToString()):
        actual = pb.Envelope.FromString(data + b"\xf8\x07\x01").SerializeToString()
        assert actual == envelope.FromString(data).SerializeToString()


def test_no_retained_envelope_or_payload() -> None:
    enabled = gc.isenabled()
    gc.disable()
    try:
        msg = pb.Envelope(
            workflow_activation=pb.WorkflowActivation(replay_json=b"x" * (1 << 20)),
        )
        copied = pb.Envelope()
        copied.CopyFrom(msg)
        decoded = pb.Envelope.FromString(msg.SerializeToString())
        lazy = pb.Envelope()
        _ = lazy.activity_task.task.token
        refs = [weakref.ref(item) for item in (msg, copied, decoded, lazy)]
        payloads = [
            weakref.ref(item.workflow_activation) for item in (msg, copied, decoded)
        ]
        del msg, copied, decoded, lazy
        assert all(ref() is None for ref in refs + payloads)
    finally:
        if enabled:
            gc.enable()


def test_lazy_presence_and_detached_children() -> None:
    msg = pb.Envelope()
    token = msg.activity_task.task.token
    assert msg.WhichOneof("body") is None
    token.attempt_id = "first"
    assert msg.WhichOneof("body") == "activity_task"
    assert msg.activity_task.task.HasField("token")
    old = msg.ready
    msg.CopyFrom(pb.Envelope(workflow_completion=pb.WorkflowCompletion()))
    old.slots = 2
    assert msg.WhichOneof("body") == "workflow_completion"
    orphan = msg.ready
    del msg
    orphan.slots = 3
    assert orphan.slots == 3


@pytest.mark.parametrize(
    "data",
    [
        b"\x00",  # No field zero.
        b"\x88\x80\x80\x80\x80\x00\x01",  # More than five tag bytes.
        b"\x80\x80\x80\x80\x10\x00",  # Out-of-range tag.
        b"\x08\x80",  # Missing end of varint.
        b"\x08" + b"\xff" * 9 + b"\x02",  # More than 64 bits.
        b"\x08\x80\x80\x80\x80\x10",  # Overflow of protocol_major.
        b"\x0a\x00",  # Wrong wire type.
        b"\x1a\x01\xff",  # Invalid UTF-8.
        b"\x6a\x02\x08",  # Truncated submessage.
        b"\xfa\x07\x02\x00",  # Truncated unknown bytes.
        b"\xf9\x07\x00",  # Truncated unknown fixed64.
        b"\xfd\x07\x00",  # Truncated unknown fixed32.
        b"\xff\x07",  # Undefined wire type.
    ],
)
def test_invalid_fields_rejected(data: bytes) -> None:
    with pytest.raises(ValueError, match=r"invalid|truncated|exceeds|wire|decode"):
        pb.Envelope.FromString(data)


def test_decode_budgets_and_integer_ranges() -> None:
    with pytest.raises(ValueError, match="too large"):
        pb.Envelope.FromString(bytes(executor.MAX + 1))
    # Two fields per ready message. All children share the frame budget.
    block = b"\x62\x02\x08\x01" * 32768
    assert pb.Envelope.FromString(block).ready.slots == 1
    with pytest.raises(ValueError, match="field limit"):
        pb.Envelope.FromString(block + b"\x08\x02")
    with pytest.raises(ValueError, match="out of range"):
        pb.Ready(slots=-1)
    with pytest.raises(ValueError, match="out of range"):
        pb.Token(epoch=1 << 64)
    with pytest.raises(ValueError, match="out of range"):
        pb.Task(deadline_unix_ms=1 << 63)


def test_nesting_limit(monkeypatch: pytest.MonkeyPatch) -> None:
    # The current schema is acyclic. Lower the cap to exercise its boundary.
    monkeypatch.setattr(pb, "_MAX_DEPTH", 1)
    msg = pb.Envelope(workflow_activation=pb.WorkflowActivation())
    assert pb.Envelope.FromString(msg.SerializeToString()) == msg
    msg.workflow_activation.task.SetInParent()
    with pytest.raises(ValueError, match="nesting limit"):
        pb.Envelope.FromString(msg.SerializeToString())


async def test_bad_frame_stops_dispatch() -> None:
    msg = pb.Envelope(
        protocol_major=executor.MAJOR,
        worker_session_id="s",
        executor_id="e",
        correlation_id="job",
        activity_task=pb.ActivityTask(),
    ).SerializeToString()
    bad = msg + b"\x08\x80"
    good = len(msg).to_bytes(4, "big") + msg
    for frame in (
        bytes(4),
        (executor.MAX + 1).to_bytes(4, "big"),
        len(bad).to_bytes(4, "big") + bad,
    ):
        reader = asyncio.StreamReader()
        reader.feed_data(frame + good)
        reader.feed_eof()
        channel = _Channel("s", "e", reader, Mock(), slots=2)
        with pytest.raises(ValueError, match=r"size|truncated varint"):
            await asyncio.wait_for(channel.serve("blocking_io", None), timeout=1)
        assert not channel._active  # noqa: SLF001 - No dispatch.
        assert await reader.read() == good
