# SPDX-FileCopyrightText: Queuecumber contributors

"""Synthetic notifications supplied by the example publisher."""

import json
from pathlib import Path

VM = "11111111-2222-4333-8444-555555555555"
MESSAGE = "a0000000-1111-4222-8333-000000000001"
NEXT_VM = "aaaaaaaa-bbbb-4ccc-8ddd-eeeeeeeeeeee"
NEXT_MESSAGE = "a0000000-1111-4222-8333-000000000002"


def sample(name: str) -> bytes:
    """Read the exact bytes that the local provider will publish."""
    return Path(__file__).with_name(f"{name}.json").read_bytes()


def next_create(*, versioned: bool) -> bytes:
    """Build a different creation notification for the rotation exercise."""
    if versioned:
        notice = json.loads(sample("versioned"))
        notice["payload"]["nova_object.data"]["uuid"] = NEXT_VM
        notice["message_id"] = NEXT_MESSAGE
        return json.dumps(
            {"oslo.version": "2.0", "oslo.message": json.dumps(notice)},
        ).encode()

    notice = json.loads(sample("legacy"))
    notice["payload"]["instance_id"] = NEXT_VM
    notice["message_id"] = NEXT_MESSAGE
    return json.dumps(notice).encode()
