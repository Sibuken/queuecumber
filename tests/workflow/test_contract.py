import pytest

import queuecumber as q


@pytest.mark.parametrize(
    "target,method",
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
def test_api(target, method):
    assert callable(getattr(target, method))
