# SPDX-FileCopyrightText: Queuecumber contributors

"""Replay recorded workflows and reject unsupported handler behavior."""

import asyncio
import json
import secrets
import subprocess
import time
from pathlib import Path

import pytest

from examples import snapshot
from examples.snapshot import SnapshotRequest, create_snapshot, prepare_snapshot
from queuecumber import App, OnFailure, RetryPolicy, WorkflowContext, activate
from queuecumber.workflow import deterministic

archive = json.loads(Path("tests/recovery/snapshot.json").read_text())[
    "expected_projection"
]


async def test_ac107() -> None:
    with pytest.raises(RuntimeError):
        await create_snapshot(SnapshotRequest("x"))
    for n in (1, 3, 5, 7, 9):
        decision = await activate(
            prepare_snapshot,
            archive[0]["input"],
            archive[:n],
            "run",
        )
        event = archive[n]
        if n == 9:
            assert decision == {"success": event["value"]}
        else:
            assert decision == {
                "command": {k: v for k, v in event.items() if k != "event"},
            }
    with pytest.raises(TypeError):
        create_snapshot("x")
    with pytest.raises(TypeError):
        create_snapshot(None, SnapshotRequest("x"))


@pytest.mark.parametrize(
    ("case", "recorded", "expected"),
    [
        ("zero", 0.0, "success"),
        ("large", 10**16, "success"),
        ("plain", 1, "divergence"),
        ("plain", True, "divergence"),
        ("plain", 2.0, "divergence"),
    ],
)
async def test_ac108_terminal_jsonb_numbers(
    case: str,
    recorded: float,
    expected: str,
) -> None:
    @App("cloud").workflow(name="numbers.run.v1")
    async def number(_ctx: WorkflowContext, key: str) -> dict:
        return {"value": {"zero": -0.0, "large": 1e16, "plain": 1.0}[key]}

    history = [{"event": "WorkflowSucceeded", "value": {"value": recorded}}]
    decision = await activate(number, case, history, "run")
    assert expected in decision


async def test_ac108() -> None:
    bad = [*archive]
    bad[1] = dict(bad[1], handler="different")
    diff = (await activate(prepare_snapshot, archive[0]["input"], bad, "run"))[
        "divergence"
    ]
    assert diff["seq"] == 2
    assert diff["expected"] != diff["actual"]
    assert "divergence" in await activate(
        prepare_snapshot,
        {"volume_id": "changed"},
        archive,
        "run",
    )
    assert await activate(prepare_snapshot, archive[0]["input"], archive, "run") == {
        "success": "snap-42",
    }
    with pytest.raises(ValueError, match="unsupported workflow reference time"):

        @App("bad").workflow
        async def clock(_ctx: WorkflowContext, _x: str) -> str:
            return str(time.time())

    for bad_policy in (
        {"max_attempts": 0},
        {"initial_delay_ms": -1},
        {"jitter": "bad"},
    ):
        with pytest.raises(ValueError, match="invalid retry policy"):
            RetryPolicy(**bad_policy)


def test_ac107_pyrefly() -> None:
    subprocess.run(["pyrefly", "check"], check=True, timeout=45)
    p = subprocess.run(
        ["pyrefly", "check", "tests/recovery/types_bad.py"],
        check=False,
        capture_output=True,
        text=True,
        timeout=45,
    )
    assert p.returncode != 0
    assert all(
        code in p.stderr + p.stdout
        for code in ("bad-argument-type", "bad-argument-count")
    )


async def test_ac108_runtime_and_terminal(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr(snapshot, "create_snapshot", time.time)
    decision = await activate(prepare_snapshot, archive[0]["input"], archive, "run")
    assert decision["divergence"]["seq"] == 2
    monkeypatch.undo()
    for change in ({"value": "wrong"}, {"event": "WorkflowFailed"}):
        altered = [*archive[:-1], archive[-1] | change]
        assert (await activate(prepare_snapshot, archive[0]["input"], altered, "run"))[
            "divergence"
        ]["seq"] == 10


def test_ac108_invalid_operations() -> None:
    async def clock(_x: str) -> str:
        return str(time.time())

    async def choice(x: str) -> str:
        return secrets.choice(x)

    async def file_io(x: str) -> str:
        return await asyncio.to_thread(Path(x).read_text)

    for fn in (clock, choice, file_io):
        with pytest.raises(ValueError, match="unsupported workflow reference"):
            App("bad").workflow(fn)


async def test_deterministic_cache_skips_disassembly_but_catches_monkeypatch(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    import dis  # noqa: PLC0415

    # Warm the cache for prepare_snapshot.
    assert await activate(prepare_snapshot, archive[0]["input"], archive, "run") == {
        "success": "snap-42",
    }

    calls = 0
    real_get_instructions = dis.get_instructions

    def counting_get_instructions(*args: object, **kwargs: object) -> object:
        nonlocal calls
        calls += 1
        return real_get_instructions(*args, **kwargs)  # type: ignore[arg-type]

    monkeypatch.setattr(dis, "get_instructions", counting_get_instructions)
    assert await activate(prepare_snapshot, archive[0]["input"], archive, "run") == {
        "success": "snap-42",
    }
    assert calls == 0

    # A tampered global must still invalidate the cached snapshot and diverge.
    monkeypatch.setattr(snapshot, "create_snapshot", time.time)
    decision = await activate(prepare_snapshot, archive[0]["input"], archive, "run")
    assert decision["divergence"]["seq"] == 2
    assert calls == 1  # Only inspect.getclosurevars re-runs on invalidation.


@pytest.mark.parametrize(
    ("old", "new"),
    [(True, 1), (1, 1.0), (True, 1.0), (False, -0.0), (10**16 + 1, 1e16)],
)
async def test_compensation_replay(old: object, new: object) -> None:
    app = App("rollback")

    @app.activity(name="undo")
    async def undo(value: dict) -> dict:
        return value

    @app.workflow(name="reserve")
    async def reserve(ctx: WorkflowContext, value: dict) -> str:
        ctx.defer(undo, value)
        ctx.defer(undo, {"id": 2}, on_failure=OnFailure.CONTINUE)
        return "ok"

    value = {"items": [{"a": old, "b": 2}]}
    recorded = await activate(reserve, value, [], "run")
    first, second = [
        dict(event="CommandRecorded", **cmd) for cmd in recorded["deferred"]
    ]
    assert first["on_failure"] == "STOP"
    assert second["on_failure"] == "CONTINUE"
    first["input"] = {"items": [{"b": 2, "a": old}]}
    assert await activate(reserve, value, [first, second], "run") == {"success": "ok"}

    for history, seq in (
        ([dict(first, input={"items": [{"a": new, "b": 2}]}), second], 1),
        ([dict(first, input=second["input"]), dict(second, input=value)], 1),
        ([first, dict(second, on_failure="STOP")], 2),
    ):
        decision = await activate(reserve, value, history, "run")
        assert decision["divergence"]["seq"] == seq


def test_revalidate_workflow_code() -> None:
    async def workflow() -> float:
        return 1.0

    async def unsafe() -> float:
        return time.time()

    deterministic(workflow)
    workflow.__code__ = unsafe.__code__
    with pytest.raises(ValueError, match="unsupported workflow reference time"):
        deterministic(workflow)


@pytest.mark.parametrize("replace_code", [True, False])
def test_revalidate_helper(*, replace_code: bool) -> None:
    def helper() -> float:
        return 1.0

    def unsafe() -> float:
        return time.time()

    async def workflow() -> float:
        return helper()

    deterministic(workflow)
    if replace_code:
        helper.__code__ = unsafe.__code__
    else:
        helper = unsafe
    with pytest.raises(ValueError, match="unsupported workflow reference time"):
        deterministic(workflow)
