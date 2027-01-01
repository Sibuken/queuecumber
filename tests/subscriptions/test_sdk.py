# SPDX-FileCopyrightText: Queuecumber contributors

"""Declaration, catalog isolation, and replay for managed subscriptions."""

import json
from importlib import import_module
from pathlib import Path

import pytest

from queuecumber import App, WorkflowContext, activate, encode, schema_id
from queuecumber._runtime import catalog
from queuecumber.expressions import msg
from queuecumber.subscriptions import DefinitionConflict, PlanError, RabbitMQ

FIXTURES = Path(__file__).with_name("fixtures")


async def test_ac01_slots_routes_and_history(monkeypatch: pytest.MonkeyPatch) -> None:
    app = App("cloud")

    @app.workflow(name="resources.wait.v1", signals=(str,))
    async def receive(ctx: WorkflowContext, _key: str) -> str:
        return await ctx.wait_signal(str)

    monkeypatch.setattr(catalog, "get_app", lambda: app)
    before = catalog.export()
    assert "subscriptions" not in before
    step = await activate(receive, "key", [], "run")
    history = [
        {"event": "CommandRecorded", **step["command"]},
        {"event": "SignalConsumed", "step_id": "s1", "value": "ok"},
    ]
    assert await activate(receive, "key", history, "run") == {"success": "ok"}
    assert not app.subscriptions
    events = app.subscription("resources", "1", RabbitMQ("ready"))
    events.when(predicate=True).signal(
        str,
        signal_id="event",
        workflow_id="address",
        payload="ok",
    )
    assert app.subscriptions["resources", "1"] is events
    with pytest.raises(DefinitionConflict):
        app.subscription("resources", "1", RabbitMQ("different"))
    after = catalog.export()
    assert after.pop("subscriptions") == [events.export()]
    assert before == after
    assert list(app.handlers) == ["resources.wait.v1"]
    assert await activate(receive, "key", [], "run") == step
    assert await activate(receive, "key", history, "run") == {"success": "ok"}
    with pytest.raises(DefinitionConflict):
        events.when(predicate=True).signal(
            str,
            signal_id="x",
            workflow_id="y",
            payload="ok",
        )
    other = App("other")
    other.subscriptions["resources", "1"] = events
    monkeypatch.setattr(catalog, "get_app", lambda: other)
    with pytest.raises(DefinitionConflict):
        catalog.export()


def test_ac02_reference(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.syspath_prepend(str(FIXTURES))
    resources = import_module("resources")
    expected = json.loads(
        (Path("crates/queuecumber/tests/fixtures/plan.json")).read_bytes(),
    )
    plan = resources.events.export()
    assert encode(plan) == encode(expected)
    plan["rules"].clear()
    assert encode(resources.events.export()) == encode(expected)
    assert resources.events.export()["rules"][0]["schema_id"] == schema_id(
        resources.Ready,
    )


def test_ac02_closed_language() -> None:
    for expr in (msg.body.foo, ~msg.body.bar.exists(), msg.headers["x.y"][0]):
        with pytest.raises(TypeError, match=r"&.*\|.*~"):
            bool(expr)
    with pytest.raises(ValueError, match="segment"):
        _ = msg.body[-1]
    with pytest.raises(ValueError, match="segment"):
        _ = msg.body[True]
    app = App("cloud")
    with pytest.raises(PlanError, match="version"):
        app.subscription("resources", "", RabbitMQ("ready"))
    events = app.subscription("resources", "v1", RabbitMQ("ready"))
    with pytest.raises(PlanError, match=r"resources.*rules\[0\].target"):
        events.when(predicate=True).signal(
            str,
            signal_id="id",
            run_id="a",
            workflow_id="b",
            payload="data",
        )
    with pytest.raises(PlanError, match="target"):
        events.when(predicate=True).signal(
            str,
            signal_id="id",
            run_id="a",
            expected_run_id="b",
            payload="data",
        )
    with pytest.raises(PlanError, match="payload"):
        events.when(predicate=True).signal(
            str,
            signal_id="id",
            workflow_id="wf",
            payload=lambda: 0,
        )
    events.when(predicate=True).signal(
        str,
        signal_id="id",
        workflow_id="wf",
        payload=msg.body,
    )
    with pytest.raises(PlanError, match=r"resources.*rules\[0\].schema_id"):
        events.export()


@pytest.mark.parametrize(
    "operation",
    [
        "exists",
        "is_null",
        "is_string",
        "is_object",
        "require",
        "parse_json",
        "decode_base64",
        "lower",
        "upper",
        "length",
        "first",
        "as_string",
        "as_int",
        "as_float",
        "as_bool",
    ],
)
def test_ac02_function_and_method_emit_the_same_node(operation: str) -> None:
    from queuecumber import expressions

    value = msg.body["value"]
    by_method = getattr(value, operation)()
    by_function = getattr(expressions, operation)(value)
    encoder = expressions.Encoder()
    assert encoder.node(by_method) == encoder.node(by_function)
    assert encoder.node(by_function)["op"] == operation


async def test_ac07_ac26_wait_for_applied_revision() -> None:
    """A read must stay authorized and match both revisions."""
    import asyncio
    from unittest.mock import AsyncMock, Mock

    from queuecumber import Client
    from queuecumber import subscriptions as sub

    backend = Mock()
    command = backend.subscription_command = AsyncMock()
    auth = Mock(return_value=True)
    api = Client(
        App("cloud"),
        "cloud",
        "t",
        backend=backend,
        authorize=auth,
    ).subscriptions
    running = {
        "id": "a",
        "name": "demo",
        "version": "1",
        "desired_state": "ENABLED",
        "state": "RUNNING",
        "revision": 2,
        "generation": 9,
        "applied_revision": 2,
        "updated_at": "",
        "connected_at": None,
        "reconnects": 0,
        "retry_at": None,
        "error_kind": None,
        "owner": None,
        "epoch": 1,
    }
    command.side_effect = [
        {**running, "state": "RECONNECTING"},
        {**running, "applied_revision": 1},
        running,
    ]
    state = await api.wait_running("a", revision=2, timeout=2)
    assert state == sub.SubscriptionStatus(**running)
    assert command.await_count == auth.call_count == 3
    auth.assert_called_with("cloud", "t", "subscriptions.get", "a")
    command.side_effect = None
    for changes, error in [
        ({"revision": 3, "state": "FAILED"}, sub.RevisionConflict),
        ({"desired_state": "PAUSED"}, sub.InvalidState),
        ({"error": "NotFound"}, sub.NotFound),
    ]:
        command.return_value = running | changes
        with pytest.raises(error):
            await api.wait_running("a", revision=2, timeout=1)
    command.return_value = {
        **running,
        "state": "FAILED",
        "error_kind": "tls",
        "applied_revision": 1,
    }
    with pytest.raises(sub.ReaderFailed) as exc:
        await api.wait_running("a", revision=2, timeout=1)
    assert exc.value.error_kind == "tls"
    command.return_value = {**running, "state": "STOPPED"}
    auth.side_effect = [True, False]
    with pytest.raises(sub.NotFound):
        await api.wait_running("a", revision=2, timeout=2)
    auth.side_effect = None
    blocked = asyncio.Event()
    entered = asyncio.Event()

    async def hold(*_args: object) -> None:
        entered.set()
        await blocked.wait()

    command.side_effect = hold
    with pytest.raises(TimeoutError):
        await api.wait_running("a", revision=2, timeout=0.05)
    assert entered.is_set()
    entered.clear()
    task = asyncio.create_task(api.wait_running("a", revision=2, timeout=2))
    async with asyncio.timeout(1):
        await entered.wait()
    task.cancel()
    with pytest.raises(asyncio.CancelledError):
        await task
    assert all(call.args[0] == "get" for call in command.await_args_list)


async def test_ac07_wait_rejects_bad_deadlines_and_revisions() -> None:
    from unittest.mock import Mock

    from queuecumber import Client
    from queuecumber import subscriptions as sub

    backend = Mock()
    backend.subscription_command = Mock()
    api = Client(
        App("cloud"),
        "cloud",
        "t",
        backend=backend,
        authorize=lambda *_: True,
    ).subscriptions
    for timeout in (0, -1, True, float("inf"), float("nan")):
        with pytest.raises(sub.InvalidConfiguration):
            await api.wait_running("a", revision=1, timeout=timeout)
    for revision in (0, -2, True, 2**63):
        with pytest.raises(sub.InvalidConfiguration):
            await api.wait_running("a", revision=revision, timeout=1)
    backend.subscription_command.assert_not_called()


def test_ac26_connection_authorization_target() -> None:
    """A trusted allowlist pins the whole pair and never exposes inline secrets."""
    from dataclasses import replace

    from queuecumber.settings import SecretStr
    from queuecumber.subscriptions import (
        InlineCredentials,
        InvalidConfiguration,
        SecretRef,
    )

    connection = RabbitMQ.Connection(
        "BROKER.local",
        virtual_host="a",
        credentials=SecretRef("reader", version="7"),
    )
    target = connection.authorization_target("east")
    assert target == replace(connection, host="broker.local").authorization_target(
        "east",
    )
    assert target != connection.authorization_target("west")
    for changed in (
        replace(connection, host="other"),
        replace(connection, port=5672),
        replace(connection, virtual_host="b"),
        replace(connection, tls_profile="local"),
        replace(connection, credentials=SecretRef("reader", version="8")),
        replace(connection, credentials=SecretRef("other", version="7")),
    ):
        assert target != changed.authorization_target("east")
    inline = replace(
        connection,
        credentials=InlineCredentials("private-user", SecretStr("private-value"), "7"),
    )
    serialized = inline.authorization_target("east")
    assert target != serialized
    assert "private" not in serialized
    with pytest.raises(InvalidConfiguration):
        connection.authorization_target("bad/name")
    with pytest.raises(InvalidConfiguration):
        replace(connection, host="amqp://bad").authorization_target("east")
