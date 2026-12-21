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
from queuecumber import App, RetryPolicy, WorkflowContext, activate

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
