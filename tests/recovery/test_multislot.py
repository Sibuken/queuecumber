# SPDX-FileCopyrightText: Queuecumber contributors

"""Exercise multiplexed async_io execution in one Python executor process."""

import asyncio
import importlib
import json
import os
import socket
import subprocess
import sys
from concurrent.futures import ThreadPoolExecutor
from threading import Event, Thread
from typing import TYPE_CHECKING
from unittest.mock import AsyncMock, Mock
from uuid import uuid4

import pytest

from queuecumber import ActivityContext, App
from queuecumber._runtime import executor as executor_mod
from queuecumber._runtime import executor_pb2 as pb
from queuecumber._runtime.executor import _ActiveTask, _Channel

if TYPE_CHECKING:
    from pathlib import Path

_APP_SOURCE = """
import asyncio
import os
import threading
import time

from queuecumber import ActivityContext, App, WorkflowContext

app = App("multislot")
_barrier = asyncio.Barrier(3)
_short_cancelled = asyncio.Event()
_sync_barrier = threading.Barrier(3)
app.rate_policy("api", rate=10.0, burst=10)


@app.lifespan(pool="async_io")
async def _io_res():
    yield "io-res"


@app.lifespan(pool="blocking_io")
async def _blk_res():
    yield "blk-res"


@app.activity(name="io.concurrent.v1", pool="async_io")
async def concurrent(ctx: ActivityContext[str], value: str) -> str:
    await _barrier.wait()
    await ctx.heartbeat()
    await asyncio.sleep(0.05)
    return f"{os.getpid()}:{value}"


@app.activity(name="io.resource.v1", pool="async_io")
async def io_resource(ctx: ActivityContext[str], value: str) -> str:
    await asyncio.sleep(0.02)
    return f"{os.getpid()}:{ctx.resources}:{value}"


@app.activity(name="io.cancellable.v1", pool="async_io")
async def cancellable(ctx: ActivityContext[str], value: str) -> str:
    if value == "wait-cancel":
        while not ctx.cancel_requested:
            await asyncio.sleep(0.01)
        return "cancelled"
    await asyncio.sleep(0.15)
    return "sibling-ok"


@app.activity(name="io.heartbeat.v1", pool="async_io", heartbeat_timeout=0.15)
async def stuck_heartbeat(ctx: ActivityContext[None], value: str) -> str:
    if value == "block":
        time.sleep(0.25)
        return "late success"
    if value == "ok":
        for _ in range(5):
            await asyncio.sleep(0.05)
            await ctx.heartbeat()
        return "healthy"
    if value == "observe":
        await asyncio.wait_for(_short_cancelled.wait(), 4)
        return "cancelled"
    try:
        await asyncio.sleep(10 if value in ("hang", "catch") else 0.25)
    except asyncio.CancelledError:
        if value == "catch":
            return "ignored timeout"
        _short_cancelled.set()
        raise
    return "healthy"


@app.activity(name="blk.concurrent.v1", pool="blocking_io")
def blk_concurrent(ctx: ActivityContext[str], value: str) -> str:
    _sync_barrier.wait(timeout=5)
    ctx.heartbeat_sync()
    time.sleep(0.05)
    return f"{os.getpid()}:{ctx.resources}:{value}"


@app.activity(name="blk.heartbeat.v1", pool="blocking_io", heartbeat_timeout=0.15)
def blk_heartbeat(ctx: ActivityContext[str], value: str) -> str:
    if value == "coop-hang":
        while not ctx.cancel_requested:
            time.sleep(0.01)
        return "coop-stopped"
    time.sleep(0.25)
    return "blk-healthy"


@app.workflow(name="wf.echo.v1")
async def wf_echo(_ctx: WorkflowContext, value: str) -> str:
    return value
"""


def _frame(env: pb.Envelope) -> bytes:
    raw = env.SerializeToString()
    return len(raw).to_bytes(4, "big") + raw


async def _recv(reader: asyncio.StreamReader) -> pb.Envelope:
    size = int.from_bytes(await reader.readexactly(4), "big")
    return pb.Envelope.FromString(await reader.readexactly(size))


def _env(session: str, executor_id: str, corr: str, **body: object) -> pb.Envelope:
    return pb.Envelope(
        protocol_major=2,
        worker_session_id=session,
        executor_id=executor_id,
        correlation_id=corr,
        **body,
    )


def _activity_env(
    peer: tuple[str, str],
    app: App,
    handler_name: str,
    value: str,
    *,
    heartbeat_timeout_ms: int = 0,
) -> tuple[str, pb.Token, pb.Envelope]:
    session, executor_id = peer
    attempt = str(uuid4())
    token = pb.Token(
        namespace="cloud",
        tenant_id="t1",
        run_id=str(uuid4()),
        command_id=str(uuid4()),
        attempt_id=attempt,
        epoch=1,
        step_id="s1",
    )
    handler = app.handlers[handler_name]
    task = pb.Task(
        token=token,
        handler=handler_name,
        input=pb.Payload(
            codec="json",
            schema_id=handler.definition["input"],
            inline_data=json.dumps(value).encode(),
        ),
        registration_id=handler.registration,
    )
    env = _env(
        session,
        executor_id,
        attempt,
        activity_task=pb.ActivityTask(
            task=task,
            effect_id=str(uuid4()),
            attempt_number=1,
            heartbeat_timeout_ms=heartbeat_timeout_ms,
        ),
    )
    return attempt, token, env


def _workflow_env(
    peer: tuple[str, str],
    app: App,
    handler_name: str,
    value: str,
) -> tuple[str, pb.Token, pb.Envelope]:
    session, executor_id = peer
    attempt = str(uuid4())
    token = pb.Token(
        namespace="cloud",
        tenant_id="t1",
        run_id=str(uuid4()),
        command_id=str(uuid4()),
        attempt_id=attempt,
        epoch=1,
        step_id="",
    )
    handler = app.handlers[handler_name]
    task = pb.Task(
        token=token,
        handler=handler_name,
        input=pb.Payload(
            codec="json",
            schema_id=handler.definition["input"],
            inline_data=json.dumps(value).encode(),
        ),
        registration_id=handler.registration,
    )
    env = _env(
        session,
        executor_id,
        attempt,
        workflow_activation=pb.WorkflowActivation(
            task=task,
            base_revision=1,
            replay_json=json.dumps(
                {"revision": 1, "commands": [], "answers": {}},
            ).encode(),
        ),
    )
    return attempt, token, env


async def _handshake(  # noqa: PLR0913
    reader: asyncio.StreamReader,
    writer: asyncio.StreamWriter,
    peer: tuple[str, str],
    slots: int,
    *,
    heartbeat_interval_ms: int = 40,
    pool: str = "async_io",
) -> None:
    session, executor_id = peer
    hello = await _recv(reader)
    assert hello.register_executor.pool == pool
    assert hello.register_executor.slots == slots
    writer.write(
        _frame(
            _env(
                session,
                executor_id,
                hello.correlation_id,
                registered=pb.Registered(
                    max_frame_bytes=executor_mod.MAX,
                    heartbeat_interval_ms=heartbeat_interval_ms,
                ),
            ),
        ),
    )
    await writer.drain()
    ready = await _recv(reader)
    assert ready.ready.slots == slots


async def _collect_completions(
    reader: asyncio.StreamReader,
    writer: asyncio.StreamWriter,
    peer: tuple[str, str],
    count: int,
) -> tuple[dict[str, pb.ActivityCompletion], list[pb.Heartbeat]]:
    session, executor_id = peer
    outcomes: dict[str, pb.ActivityCompletion] = {}
    heartbeats: list[pb.Heartbeat] = []
    while len(outcomes) < count:
        msg = await asyncio.wait_for(_recv(reader), 5)
        if msg.HasField("heartbeat"):
            heartbeats.append(msg.heartbeat)
            continue
        assert msg.HasField("activity_completion")
        outcomes[msg.correlation_id] = msg.activity_completion
        writer.write(
            _frame(
                _env(
                    session,
                    executor_id,
                    msg.correlation_id,
                    completion_ack=pb.CompletionAck(
                        token=msg.activity_completion.token,
                        status=1,
                        revision=2,
                    ),
                ),
            ),
        )
        await writer.drain()
    return outcomes, heartbeats


async def _drain_and_wait(
    reader: asyncio.StreamReader,
    writer: asyncio.StreamWriter,
    peer: tuple[str, str],
    proc: subprocess.Popen,
) -> None:
    session, executor_id = peer
    drain_corr = str(uuid4())
    writer.write(_frame(_env(session, executor_id, drain_corr, drain=pb.Drain())))
    await writer.drain()
    drained = await asyncio.wait_for(_recv(reader), 5)
    while drained.HasField("heartbeat"):
        drained = await asyncio.wait_for(_recv(reader), 5)
    assert drained.correlation_id == drain_corr
    assert drained.HasField("drained")
    assert proc.wait(timeout=5) == 0


def _spawn_app(
    tmp_path: Path,
    slots: int,
    pool: str = "async_io",
) -> tuple[socket.socket, subprocess.Popen, tuple[str, str]]:
    app_file = tmp_path / "multislot_fixture.py"
    if not app_file.exists():
        app_file.write_text(_APP_SOURCE)
    session = str(uuid4())
    executor_id = str(uuid4())
    parent_sock, child_sock = socket.socketpair()
    env = dict(
        os.environ,
        PYTHONPATH=f"{tmp_path}:python:.",
        QUEUECUMBER_APP="multislot_fixture:app",
        QUEUECUMBER_BUILD="test-build",
    )
    proc = subprocess.Popen(  # noqa: S603 - Launches Python executor under test.
        [
            sys.executable,
            "-m",
            "queuecumber._runtime.executor",
            pool,
            session,
            executor_id,
            str(slots),
        ],
        stdin=child_sock,
        env=env,
    )
    child_sock.close()
    return parent_sock, proc, (session, executor_id)


def _load_fixture(tmp_path: Path) -> App:
    app_file = tmp_path / "multislot_fixture.py"
    if not app_file.exists():
        app_file.write_text(_APP_SOURCE)
    if str(tmp_path) not in sys.path:
        sys.path.insert(0, str(tmp_path))
    return importlib.import_module("multislot_fixture").app


async def test_multislot_concurrent_execution_same_pid_and_drain(
    tmp_path: Path,
) -> None:
    app = _load_fixture(tmp_path)
    parent_sock, proc, peer = _spawn_app(tmp_path, slots=3)
    try:
        reader, writer = await asyncio.open_unix_connection(sock=parent_sock)
        await _handshake(reader, writer, peer, slots=3)

        # A Barrier(3) inside the activity proves all 3 overlap in ONE process.
        tasks = [
            _activity_env(peer, app, "io.concurrent.v1", f"job-{i}") for i in range(3)
        ]
        for _, _, env in tasks:
            writer.write(_frame(env))
        await writer.drain()

        # Issue Drain while all 3 tasks are active.
        session, executor_id = peer
        drain_corr = str(uuid4())
        writer.write(_frame(_env(session, executor_id, drain_corr, drain=pb.Drain())))
        await writer.drain()

        outcomes, heartbeats = await _collect_completions(reader, writer, peer, 3)
        drained = await asyncio.wait_for(_recv(reader), 5)
        while drained.HasField("heartbeat"):
            drained = await asyncio.wait_for(_recv(reader), 5)
        assert drained.correlation_id == drain_corr
        assert drained.HasField("drained")
        assert proc.wait(timeout=5) == 0

        results = {
            cid: json.loads(comp.success.inline_data) for cid, comp in outcomes.items()
        }
        assert {v.split(":")[0] for v in results.values()} == {str(proc.pid)}
        assert {v.split(":")[1] for v in results.values()} == {
            "job-0",
            "job-1",
            "job-2",
        }
        assert any(len(hb.active) == 3 and hb.free_slots == 0 for hb in heartbeats)
    finally:
        if proc.poll() is None:
            proc.kill()
            proc.wait(timeout=5)


@pytest.mark.parametrize("stuck", ["hang", "catch", "block"])
async def test_multislot_per_task_cancellation_and_heartbeat_timeout(
    tmp_path: Path,
    stuck: str,
) -> None:
    app = _load_fixture(tmp_path)
    parent_sock, proc, peer = _spawn_app(tmp_path, slots=2)
    try:
        reader, writer = await asyncio.open_unix_connection(sock=parent_sock)
        await _handshake(reader, writer, peer, slots=2)
        session, executor_id = peer

        # 1. Explicit per-task Cancellation does not disrupt sibling.
        a_cancel, t_cancel, env_cancel = _activity_env(
            peer,
            app,
            "io.cancellable.v1",
            "wait-cancel",
        )
        a_sib, _, env_sib = _activity_env(peer, app, "io.cancellable.v1", "run")
        writer.write(_frame(env_cancel) + _frame(env_sib))
        await writer.drain()
        await asyncio.sleep(0.05)
        writer.write(
            _frame(
                _env(
                    session,
                    executor_id,
                    a_cancel,
                    cancellation=pb.Cancellation(token=t_cancel, reason="CANCELLED"),
                ),
            ),
        )
        await writer.drain()
        outcomes, _ = await _collect_completions(reader, writer, peer, 2)
        assert json.loads(outcomes[a_cancel].success.inline_data) == "cancelled"
        assert json.loads(outcomes[a_sib].success.inline_data) == "sibling-ok"

        # 2. Per-task heartbeat_timeout_ms cancels stuck task without killing sibling.
        a_hang, _, env_hang = _activity_env(
            peer,
            app,
            "io.heartbeat.v1",
            stuck,
            heartbeat_timeout_ms=150,
        )
        a_ok, t_ok, env_ok = _activity_env(
            peer,
            app,
            "io.heartbeat.v1",
            "ok",
            heartbeat_timeout_ms=1000 if stuck == "block" else 150,
        )
        writer.write(_frame(env_hang) + _frame(env_ok))
        await writer.drain()
        hb_outcomes, heartbeats = await _collect_completions(reader, writer, peer, 2)
        assert hb_outcomes[a_hang].HasField("unknown")
        assert hb_outcomes[a_hang].unknown.code == "HEARTBEAT_TIMEOUT"
        assert any(t_ok in hb.reported_by_handler for hb in heartbeats)
        assert json.loads(hb_outcomes[a_ok].success.inline_data) == "healthy"
        assert proc.poll() is None

        await _drain_and_wait(reader, writer, peer, proc)
    finally:
        if proc.poll() is None:
            proc.kill()
            proc.wait(timeout=5)


async def test_late_slot_shortens_heartbeat_wait(tmp_path: Path) -> None:
    app = _load_fixture(tmp_path)
    parent_sock, proc, peer = _spawn_app(tmp_path, slots=2)
    try:
        reader, writer = await asyncio.open_unix_connection(sock=parent_sock)
        await _handshake(reader, writer, peer, slots=2, heartbeat_interval_ms=750)
        sibling, token, waiting = _activity_env(
            peer,
            app,
            "io.heartbeat.v1",
            "observe",
        )
        writer.write(_frame(waiting))
        await writer.drain()
        # The monitor has started a long interval for the first slot.
        first = await asyncio.wait_for(_recv(reader), 5)
        assert list(first.heartbeat.active) == [token]
        short, _, activity = _activity_env(
            peer,
            app,
            "io.heartbeat.v1",
            "short",
            heartbeat_timeout_ms=80,
        )
        writer.write(_frame(activity))
        await writer.drain()
        outcomes, _ = await _collect_completions(reader, writer, peer, 2)
        assert outcomes[short].unknown.code == "HEARTBEAT_TIMEOUT"
        assert json.loads(outcomes[sibling].success.inline_data) == "cancelled"
        await _drain_and_wait(reader, writer, peer, proc)
    finally:
        if proc.poll() is None:
            proc.kill()
            proc.wait(timeout=5)


@pytest.mark.parametrize("report_ms", [125, 150, 160])
@pytest.mark.parametrize("threaded", [False, True])
async def test_heartbeat_before_queued_monitor(
    monkeypatch: pytest.MonkeyPatch,
    report_ms: int,
    *,
    threaded: bool,
) -> None:
    loop = asyncio.get_running_loop()
    start = now = loop.time()
    monkeypatch.setattr(loop, "time", lambda: now)
    tick = asyncio.Event()
    app = App("queued")

    def advance_clock() -> None:
        nonlocal now
        now = start + 0.185

    @app.activity(name="io.report.v1", pool="async_io", heartbeat_timeout=0.15)
    async def report(ctx: ActivityContext[None], value: str) -> str:
        nonlocal now
        now = start + report_ms / 1000
        loop.call_soon(advance_clock)
        tick.set()  # Queue the monitor before reporting, without yielding to it.
        if threaded:
            thread = Thread(target=ctx.heartbeat_sync)
            thread.start()
            thread.join()
            await asyncio.sleep(0)
        else:
            await ctx.heartbeat()
        return value

    async def wait_for_tick(_interval: float) -> None:
        await tick.wait()
        tick.clear()

    peer = ("session", "executor")
    channel = _Channel(
        *peer,
        asyncio.StreamReader(),
        Mock(spec=asyncio.StreamWriter),
        slots=2,
    )
    completion = AsyncMock()
    monkeypatch.setattr(executor_mod, "get_app", lambda: app)
    monkeypatch.setattr(channel, "_wait_for_heartbeat", wait_for_tick)
    monkeypatch.setattr(channel, "_send_and_ack", completion)
    _, _, env = _activity_env(peer, app, "io.report.v1", "ok", heartbeat_timeout_ms=150)
    monitor = asyncio.create_task(channel._heartbeat_loop(1))  # noqa: SLF001
    try:
        channel._spawn_task("async_io", env, None)  # noqa: SLF001
        await asyncio.gather(*channel._workers)  # noqa: SLF001
    finally:
        await channel._stop_tasks(monitor)  # noqa: SLF001
    assert completion.await_args is not None
    result = completion.await_args.args[1]["activity_completion"]
    if report_ms < 150:
        assert result.HasField("success")
    else:
        assert result.unknown.code == "HEARTBEAT_TIMEOUT"


async def test_grace_period_escalation_calls_os_exit(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    exited: list[int] = []

    def fake_exit(code: int) -> None:
        exited.append(code)
        raise SystemExit(code)

    monkeypatch.setattr(executor_mod.os, "_exit", fake_exit)
    reader = asyncio.StreamReader()

    class DummyWriter:
        def write(self, data: bytes) -> None:
            pass

        async def drain(self) -> None:
            pass

    channel = _Channel(
        "session",
        "executor",
        reader,
        DummyWriter(),  # type: ignore[arg-type]
        slots=2,
        _grace_s=0.05,
    )

    stop = asyncio.Event()

    async def ignore_cancel() -> None:
        try:
            await stop.wait()
        except asyncio.CancelledError:
            while not stop.is_set():
                entry.progress.set()
                await asyncio.sleep(0.005)

    token = pb.Token(attempt_id="stuck")
    task = asyncio.create_task(ignore_cancel())
    entry = _ActiveTask(
        corr="stuck",
        token=token,
        progress=asyncio.Event(),
        cancel=asyncio.Event(),
        heartbeat_timeout_s=0.05,
        last_progress=0.0,
        ack_future=asyncio.get_running_loop().create_future(),
        task=task,
    )
    channel._active["stuck"] = entry  # noqa: SLF001
    try:
        with pytest.raises(SystemExit) as exc_info:
            await asyncio.wait_for(channel._heartbeat_loop(0.02), timeout=2)  # noqa: SLF001
    finally:
        stop.set()
        await task
    assert exc_info.value.code == 70
    assert exited == [70]


async def test_single_slot_heartbeat_timeout_exits_immediately(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    exited: list[int] = []

    def fake_exit(code: int) -> None:
        exited.append(code)
        raise SystemExit(code)

    monkeypatch.setattr(executor_mod.os, "_exit", fake_exit)
    reader = asyncio.StreamReader()

    class DummyWriter:
        def write(self, data: bytes) -> None:
            pass

        async def drain(self) -> None:
            pass

    channel = _Channel(
        "session",
        "executor",
        reader,
        DummyWriter(),  # type: ignore[arg-type]
        slots=1,
        _grace_s=10.0,
    )
    task = asyncio.create_task(asyncio.sleep(10))
    entry = _ActiveTask(
        corr="silent",
        token=pb.Token(attempt_id="silent"),
        progress=asyncio.Event(),
        cancel=asyncio.Event(),
        heartbeat_timeout_s=0.05,
        last_progress=0.0,
        ack_future=asyncio.get_running_loop().create_future(),
        task=task,
    )
    channel._active["silent"] = entry  # noqa: SLF001
    with pytest.raises(SystemExit) as exc_info:
        await asyncio.wait_for(channel._heartbeat_loop(0.02), timeout=1)  # noqa: SLF001
    assert exc_info.value.code == 70
    assert exited == [70]
    assert entry.cancel_deadline is None
    assert not entry.timed_out
    task.cancel()
    with pytest.raises(asyncio.CancelledError):
        await task


@pytest.mark.parametrize("sends", [1, 2])
async def test_completion_ack_crosses_retry(
    monkeypatch: pytest.MonkeyPatch,
    sends: int,
) -> None:
    writer = Mock(spec=asyncio.StreamWriter)
    channel = _Channel("session", "executor", asyncio.StreamReader(), writer)
    token = pb.Token(attempt_id="attempt", epoch=1)
    entry = _ActiveTask(
        corr="attempt",
        token=token,
        progress=asyncio.Event(),
        cancel=asyncio.Event(),
        heartbeat_timeout_s=0,
        last_progress=0,
        ack_future=asyncio.get_running_loop().create_future(),
    )
    channel._active[entry.corr] = entry  # noqa: SLF001
    ack = _env(
        channel.session,
        channel.executor,
        entry.corr,
        completion_ack=pb.CompletionAck(token=token, status=1, revision=2),
    )
    handle = channel._handle_completion_ack  # noqa: SLF001

    def respond(_: bytes) -> None:
        if writer.write.call_count == sends:
            handle(ack)
            if sends == 2:
                handle(pb.Envelope.FromString(ack.SerializeToString()))

    writer.write.side_effect = respond
    monkeypatch.setattr(executor_mod, "_ACK_TIMEOUT_S", 0)
    await channel._send_and_ack(  # noqa: SLF001
        entry,
        {"activity_completion": pb.ActivityCompletion(token=token)},
    )
    assert writer.write.call_count == sends
    assert entry.ack_future.result() == ack
    assert not channel._active  # noqa: SLF001
    if sends == 1:
        with pytest.raises(ValueError, match="ack"):
            handle(ack)
    for field in ("status", "revision"):
        changed = pb.Envelope.FromString(ack.SerializeToString())
        setattr(changed.completion_ack, field, 3)
        with pytest.raises(ValueError, match="ack"):
            handle(changed)
    changed = pb.Envelope.FromString(ack.SerializeToString())
    changed.completion_ack.token.epoch += 1
    with pytest.raises(ValueError, match="ack"):
        handle(changed)
    loop = asyncio.get_running_loop()
    later = loop.time() + 31
    with monkeypatch.context() as clock:
        clock.setattr(loop, "time", lambda: later)
        with pytest.raises(ValueError, match="ack"):
            handle(ack)


async def test_blocking_io_multislot_concurrent_threads_and_drain(
    tmp_path: Path,
) -> None:
    app = _load_fixture(tmp_path)
    parent_sock, proc, peer = _spawn_app(tmp_path, slots=3, pool="blocking_io")
    try:
        reader, writer = await asyncio.open_unix_connection(sock=parent_sock)
        await _handshake(reader, writer, peer, slots=3, pool="blocking_io")
        tasks = [
            _activity_env(peer, app, "blk.concurrent.v1", f"job-{i}") for i in range(3)
        ]
        for _, _, env in tasks:
            writer.write(_frame(env))
        await writer.drain()
        outcomes, heartbeats = await _collect_completions(reader, writer, peer, 3)
        results = {json.loads(c.success.inline_data) for c in outcomes.values()}
        assert results == {f"{proc.pid}:blk-res:job-{i}" for i in range(3)}
        assert any(len(hb.active) == 3 and hb.free_slots == 0 for hb in heartbeats)
        await _drain_and_wait(reader, writer, peer, proc)
    finally:
        if proc.poll() is None:
            proc.kill()
            proc.wait(timeout=5)


async def test_blocking_io_cooperative_heartbeat_timeout(
    tmp_path: Path,
) -> None:
    app = _load_fixture(tmp_path)
    parent_sock, proc, peer = _spawn_app(tmp_path, slots=2, pool="blocking_io")
    try:
        reader, writer = await asyncio.open_unix_connection(sock=parent_sock)
        await _handshake(reader, writer, peer, slots=2, pool="blocking_io")
        a_hang, _, env_hang = _activity_env(
            peer,
            app,
            "blk.heartbeat.v1",
            "coop-hang",
            heartbeat_timeout_ms=150,
        )
        a_ok, _, env_ok = _activity_env(
            peer,
            app,
            "blk.heartbeat.v1",
            "ok",
            heartbeat_timeout_ms=0,
        )
        writer.write(_frame(env_hang) + _frame(env_ok))
        await writer.drain()
        outcomes, _ = await _collect_completions(reader, writer, peer, 2)
        assert outcomes[a_hang].HasField("unknown")
        assert outcomes[a_hang].unknown.code == "HEARTBEAT_TIMEOUT"
        assert json.loads(outcomes[a_ok].success.inline_data) == "blk-healthy"
        assert proc.poll() is None
        await _drain_and_wait(reader, writer, peer, proc)
    finally:
        if proc.poll() is None:
            proc.kill()
            proc.wait(timeout=5)


async def test_queued_timeout_preserves_running_sibling(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    loop = asyncio.get_running_loop()
    loop.set_default_executor(ThreadPoolExecutor(max_workers=1))
    started = asyncio.Event()
    release = Event()
    called = Event()
    app = App("saturated")

    @app.activity(name="blk.queued", pool="blocking_io")
    def work(value: str) -> str:
        if value == "sibling":
            loop.call_soon_threadsafe(started.set)
            release.wait(timeout=5)
        else:
            called.set()
        return value

    exit_process = Mock(side_effect=AssertionError("unexpected escalation"))
    monkeypatch.setattr(executor_mod.os, "_exit", exit_process)
    channel = _Channel("s", "e", asyncio.StreamReader(), Mock(), slots=2, _grace_s=0.05)
    channel.send = AsyncMock()
    sibling = asyncio.create_task(work.invoke(None, "sibling"))
    await asyncio.wait_for(started.wait(), timeout=2)
    queued = asyncio.create_task(work.invoke(None, "queued"))
    await asyncio.sleep(0)
    entry = _ActiveTask(
        corr="queued",
        token=pb.Token(attempt_id="queued"),
        progress=asyncio.Event(),
        cancel=asyncio.Event(),
        heartbeat_timeout_s=0.05,
        last_progress=loop.time(),
        ack_future=loop.create_future(),
        task=queued,
    )
    channel._active["queued"] = entry  # noqa: SLF001
    monitor = asyncio.create_task(channel._heartbeat_loop(0.01))  # noqa: SLF001
    try:
        await asyncio.wait_for(entry.cancel.wait(), timeout=2)
        await asyncio.sleep(0.1)
        assert not monitor.done()
        assert queued.cancelled()
        assert not sibling.done()
        exit_process.assert_not_called()
    finally:
        release.set()
        monitor.cancel()
        await asyncio.gather(monitor, queued, return_exceptions=True)
    assert await sibling == "sibling"
    await asyncio.to_thread(lambda: None)  # Flush the queue.
    assert not called.is_set()


async def test_blocking_io_noncooperative_thread_escalates_exit(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    import threading  # noqa: PLC0415

    from queuecumber import App  # noqa: PLC0415

    exited: list[int] = []
    release = threading.Event()

    def fake_exit(code: int) -> None:
        exited.append(code)
        raise SystemExit(code)

    monkeypatch.setattr(executor_mod.os, "_exit", fake_exit)
    app = App("sync-stuck")

    @app.activity(name="blk.stuck", pool="blocking_io")
    def stuck(value: str) -> str:
        release.wait(timeout=5)
        return value

    reader = asyncio.StreamReader()

    class DummyWriter:
        def write(self, data: bytes) -> None:
            pass

        async def drain(self) -> None:
            pass

    channel = _Channel(
        "session",
        "executor",
        reader,
        DummyWriter(),  # type: ignore[arg-type]
        slots=2,
        _grace_s=0.05,
    )
    task = asyncio.create_task(app.handlers["blk.stuck"].invoke(None, "x"))
    entry = _ActiveTask(
        corr="stuck",
        token=pb.Token(attempt_id="stuck"),
        progress=asyncio.Event(),
        cancel=asyncio.Event(),
        heartbeat_timeout_s=0.05,
        last_progress=0.0,
        ack_future=asyncio.get_running_loop().create_future(),
        task=task,
    )
    channel._active["stuck"] = entry  # noqa: SLF001
    channel._heartbeat_changed.set()  # noqa: SLF001
    try:
        with pytest.raises(SystemExit) as exc_info:
            await asyncio.wait_for(channel._heartbeat_loop(0.02), timeout=2)  # noqa: SLF001
        assert exc_info.value.code == 70
        assert exited == [70]
        task.cancel()
        await asyncio.sleep(0)
        assert not task.done()
    finally:
        release.set()
        with pytest.raises(asyncio.CancelledError):
            await task


async def test_shared_multipool_single_process_and_workflow_mux(
    tmp_path: Path,
) -> None:
    app = _load_fixture(tmp_path)
    pool = "async_io,blocking_io,workflow"
    parent_sock, proc, peer = _spawn_app(tmp_path, slots=4, pool=pool)
    try:
        reader, writer = await asyncio.open_unix_connection(sock=parent_sock)
        await _handshake(reader, writer, peer, slots=4, pool=pool)
        session, executor_id = peer
        a_wf1, _, env_wf1 = _workflow_env(peer, app, "wf.echo.v1", "w1")
        a_wf2, _, env_wf2 = _workflow_env(peer, app, "wf.echo.v1", "w2")
        a_io, _, env_io = _activity_env(peer, app, "io.resource.v1", "a1")
        a_blk, _, env_blk = _activity_env(peer, app, "blk.heartbeat.v1", "b1")
        writer.write(
            _frame(env_wf1) + _frame(env_wf2) + _frame(env_io) + _frame(env_blk),
        )
        await writer.drain()
        seen: dict[str, pb.Envelope] = {}
        while len(seen) < 4:
            msg = await asyncio.wait_for(_recv(reader), 5)
            if msg.HasField("heartbeat"):
                continue
            seen[msg.correlation_id] = msg
            tok = (
                msg.workflow_completion.token
                if msg.HasField("workflow_completion")
                else msg.activity_completion.token
            )
            writer.write(
                _frame(
                    _env(
                        session,
                        executor_id,
                        msg.correlation_id,
                        completion_ack=pb.CompletionAck(
                            token=tok,
                            status=1,
                            revision=2,
                        ),
                    ),
                ),
            )
            await writer.drain()
        assert json.loads(seen[a_wf1].workflow_completion.success.inline_data) == "w1"
        assert json.loads(seen[a_wf2].workflow_completion.success.inline_data) == "w2"
        assert (
            json.loads(seen[a_io].activity_completion.success.inline_data)
            == f"{proc.pid}:io-res:a1"
        )
        assert (
            json.loads(seen[a_blk].activity_completion.success.inline_data)
            == "blk-healthy"
        )
        await _drain_and_wait(reader, writer, peer, proc)
    finally:
        if proc.poll() is None:
            proc.kill()
            proc.wait(timeout=5)


def test_malloc_allocator_does_not_enable_idle_collection(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setenv("PYTHONMALLOC", "malloc")
    monkeypatch.delenv("QUEUECUMBER_MALLOC_TRIM", raising=False)
    load_libc = Mock()
    monkeypatch.setattr(executor_mod.ctypes, "CDLL", load_libc)
    assert executor_mod._load_malloc_trim() is None  # noqa: SLF001
    load_libc.assert_not_called()
    monkeypatch.setenv("QUEUECUMBER_MALLOC_TRIM", "1")
    assert executor_mod._load_malloc_trim() is load_libc.return_value.malloc_trim  # noqa: SLF001


async def test_delayed_idle_malloc_trim_fires_and_cancels(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    calls: list[int] = []
    monkeypatch.setattr(executor_mod, "_TRIM_DELAY_S", 0.05)

    class DummyWriter:
        def write(self, data: bytes) -> None:
            pass

        async def drain(self) -> None:
            pass

    channel = _Channel(
        "session",
        "executor",
        asyncio.StreamReader(),
        DummyWriter(),  # type: ignore[arg-type]
        slots=2,
        _malloc_trim=lambda pad: calls.append(pad) or 1,
    )
    entry = _ActiveTask(
        corr="c1",
        token=pb.Token(attempt_id="c1"),
        progress=asyncio.Event(),
        cancel=asyncio.Event(),
        heartbeat_timeout_s=0.0,
        last_progress=0.0,
        ack_future=asyncio.get_running_loop().create_future(),
    )
    channel._active["c1"] = entry  # noqa: SLF001
    channel._release_active("c1")  # noqa: SLF001
    assert calls == []
    assert channel._trim_handle is not None  # noqa: SLF001
    # Simulate cancellation before delay elapses (e.g. new task arrives).
    channel._trim_handle.cancel()  # noqa: SLF001
    channel._trim_handle = None  # noqa: SLF001
    await asyncio.sleep(0.08)
    assert calls == []
    # Re-schedule and let timer fire cleanly while idle.
    channel._active["c2"] = entry  # noqa: SLF001
    channel._release_active("c2")  # noqa: SLF001
    await asyncio.sleep(0.08)
    assert calls == [0]
