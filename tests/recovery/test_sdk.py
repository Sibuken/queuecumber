import json
import time
from pathlib import Path

import pytest

from examples.snapshot import SnapshotRequest, create_snapshot, prepare_snapshot
from queuecumber import App, RetryPolicy, WorkflowContext, activate

archive = json.loads(Path("spec/acceptance/snapshot.json").read_text())[
    "expected_projection"
]


async def test_ac107():
    with pytest.raises(RuntimeError):
        await create_snapshot(SnapshotRequest("x"))
    for n in (1, 3, 5, 7, 9):
        decision = await activate(
            prepare_snapshot, archive[0]["input"], archive[:n], "run"
        )
        event = archive[n]
        if n == 9:
            assert decision == {"success": event["value"]}
        else:
            assert decision == {
                "command": {k: v for k, v in event.items() if k != "event"}
            }
    with pytest.raises(TypeError):
        create_snapshot("x")
    with pytest.raises(TypeError):
        create_snapshot(None, SnapshotRequest("x"))


async def test_ac108():
    bad = [*archive]
    bad[1] = dict(bad[1], handler="different")
    diff = (await activate(prepare_snapshot, archive[0]["input"], bad, "run"))[
        "divergence"
    ]
    assert diff["seq"] == 2 and diff["expected"] != diff["actual"]
    assert "divergence" in await activate(
        prepare_snapshot, {"volume_id": "changed"}, archive, "run"
    )
    assert await activate(prepare_snapshot, archive[0]["input"], archive, "run") == {
        "success": "snap-42"
    }
    with pytest.raises(ValueError):

        @App("bad").workflow
        async def clock(ctx: WorkflowContext, x: str) -> str:
            return str(time.time())

    for bad_policy in (
        dict(max_attempts=0),
        dict(initial_delay_ms=-1),
        dict(jitter="bad"),
    ):
        with pytest.raises(ValueError):
            RetryPolicy(**bad_policy)


def test_ac107_pyrefly():
    import subprocess

    subprocess.run(["pyrefly", "check"], check=True, timeout=45)
    p = subprocess.run(
        ["pyrefly", "check", "tests/recovery/types_bad.py"],
        capture_output=True,
        text=True,
        timeout=45,
    )
    assert p.returncode != 0 and all(
        code in p.stderr + p.stdout
        for code in ("bad-argument-type", "bad-argument-count")
    )


async def test_ac108_runtime_and_terminal(monkeypatch):
    from examples import snapshot

    monkeypatch.setattr(snapshot, "create_snapshot", time.time)
    decision = await activate(prepare_snapshot, archive[0]["input"], archive, "run")
    assert decision["divergence"]["seq"] == 2
    monkeypatch.undo()
    for change in (dict(value="wrong"), dict(event="WorkflowFailed")):
        altered = archive[:-1] + [archive[-1] | change]
        assert (await activate(prepare_snapshot, archive[0]["input"], altered, "run"))[
            "divergence"
        ]["seq"] == 10


def test_ac108_invalid_operations():
    import random

    async def clock(x: str) -> str:
        return str(time.time())

    async def choice(x: str) -> str:
        return random.choice(x)

    async def file_io(x: str) -> str:
        return open(x).read()

    for fn in (clock, choice, file_io):
        with pytest.raises(ValueError):
            App("bad").workflow(fn)
