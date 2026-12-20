# SPDX-FileCopyrightText: Queuecumber contributors

"""Exercise framing and registration across the Rust and Python processes."""

import json
import subprocess
from uuid import uuid4

from examples.snapshot import app
from queuecumber import executor_pb2 as pb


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
        protocol_major=1,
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
    msg.protocol_major = 2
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
