# SPDX-FileCopyrightText: Queuecumber contributors

"""Check replay compatibility when workflow definitions change."""

import json
from pathlib import Path

import pytest

from queuecumber import ActivityError, App, activate

app = App("replay")
archive = json.loads(Path(__file__).with_name("v1.json").read_text())


@app.activity(name="read")
async def read(_x: str) -> str:
    """Read the input of the archived workflow."""
    pytest.fail("replay called activity")


def join(a: str, b: str) -> str:
    """Combine values during replay."""
    return a + b


async def test_ac301() -> None:
    @app.workflow(name="new")
    async def compatible(x: str) -> str:
        try:
            return join(await read(x), await read(x))
        except ActivityError as error:
            return error.code

    @app.workflow(name="short")
    async def short(x: str) -> str:
        return await read(x)

    assert await activate(compatible, "a", archive, "r") == {"success": "12"}
    assert (await activate(short, "a", archive, "r"))["divergence"]["seq"] == 4
    failed = [
        *archive[:4],
        {"event": "ActivityFailed", "step_id": "s2", "value": "LIMIT"},
    ]
    for _ in range(2):
        assert await activate(compatible, "a", failed, "r") == {"success": "LIMIT"}
    for index, change in [
        (1, {"input": "b"}),
        (3, {"registration": "old-policy"}),
        (1, {"step_id": "s2"}),
    ]:
        bad = archive.copy()
        bad[index] = bad[index] | change
        assert (await activate(compatible, "a", bad, "r"))["divergence"][
            "seq"
        ] == index + 1


async def test_ac301_order_and_terminal_suffix() -> None:
    @app.workflow(name="extended")
    async def extended(x: str) -> str:
        return join(await read(x), await read(x)) + await read(x)

    @app.workflow(name="reordered")
    async def reordered(x: str) -> str:
        return join(await read("b"), await read(x))

    assert (await activate(extended, "a", archive, "r"))["divergence"]["seq"] == 6
    ordered = archive.copy()
    ordered[3] = dict(ordered[3], input="b")
    assert (await activate(reordered, "a", ordered, "r"))["divergence"]["seq"] == 2
