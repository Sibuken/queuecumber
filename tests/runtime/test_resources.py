"""AC-201. Exercise the same lifespan manager as the IPC executor."""

import asyncio
import json
import os
import subprocess
import sys

import pytest

from queuecumber import App


def test_ac201_two_processes():
    env = dict(os.environ, QUEUECUMBER_DSN=os.environ["QUEUECUMBER_LISTEN_DSN"])
    processes = [
        subprocess.Popen(
            [sys.executable, __file__], env=env, stdout=subprocess.PIPE, text=True
        )
        for _ in range(2)
    ]
    for p in processes:
        lines = p.communicate(timeout=25)[0].splitlines()
        assert p.returncode == 0
        events = [json.loads(line) for line in lines]
        assert [x["event"] for x in events] == ["open"] + ["call"] * 100 + ["close"]
        assert {x["pid"] for x in events} == {p.pid}
        assert len({x["resource"] for x in events}) == 1
        assert len({x["session"] for x in events[1:-1]}) == 100


async def test_ac201_partial_failure():
    app = App("test")
    events = []

    @app.lifespan(pool="blocking_io")
    async def first():
        events.append("first")
        try:
            yield "client"
        finally:
            events.append("close first")

    @app.lifespan(pool="blocking_io")
    async def second():
        events.append("second")
        try:
            raise RuntimeError("unavailable")
            yield
        finally:
            events.append("close second")

    with pytest.raises(RuntimeError, match="unavailable"):
        async with app.resources("blocking_io"):
            pytest.fail("unhealthy process advertised")
    assert events == ["first", "second", "close second", "close first"]


async def exercise():
    from examples.lab.runtime import app, short
    from queuecumber import ActivityContext

    async with app.resources("async_io") as resources:

        async def run(i):
            ctx = ActivityContext(resources, "run", "s1", str(i), "effect", 0)
            assert await short.invoke(ctx, "ping") == "ping"

        for i in range(0, 100, 2):
            await asyncio.gather(run(i), run(i + 1))


if __name__ == "__main__":
    asyncio.run(exercise())


def test_ac202_routing():
    app = App("test")

    def sync(x: str) -> str:
        return x

    async def asynchronous(x: str) -> str:
        return x

    assert app.activity(sync, name="sync").definition["pool"] == "isolated"
    assert app.activity(asynchronous, name="async").definition["pool"] == "async_io"
    assert (
        app.activity(sync, name="threaded", pool="blocking_io").definition["pool"]
        == "blocking_io"
    )
    assert (
        app.activity(asynchronous, name="forced", pool="isolated").definition["pool"]
        == "isolated"
    )
    for fn, pool in [
        (sync, "async_io"),
        (asynchronous, "blocking_io"),
        (sync, "other"),
    ]:
        with pytest.raises(ValueError):
            app.activity(fn, name=pool, pool=pool)
