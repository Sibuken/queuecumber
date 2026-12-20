# SPDX-FileCopyrightText: Queuecumber contributors

"""Check the public methods for controlling workflow execution."""

import pytest

import queuecumber as q


@pytest.mark.parametrize(
    ("target", "method"),
    [
        (q.WorkflowContext, "spawn"),
        (q.Client, "signal"),
        (q.WorkflowContext, "defer"),
        (q.Client, "cancel"),
        (q.ActivityContext, "heartbeat"),
        (q.Client, "get_run"),
        (q.Client, "rerun"),
    ],
    ids=[f"ac{i}" for i in range(302, 309)],
)
def test_api(target: type, method: str) -> None:
    assert callable(getattr(target, method))
