# SPDX-FileCopyrightText: Queuecumber contributors

"""AC03-05, AC28. Black box comparisons against the shipped Rust program."""

import json
import subprocess
from dataclasses import dataclass, field
from importlib import import_module
from pathlib import Path

import pytest

from queuecumber import App, WorkflowContext, encode, schema_id, typed
from queuecumber.expressions import msg
from queuecumber.subscriptions import PlanError, RabbitMQ

ROOT = Path("crates/queuecumber/tests/fixtures")
CASES = json.loads((ROOT / "deliveries.json").read_bytes())


@pytest.fixture(autouse=True)
def source_binary(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr(
        "queuecumber.subscriptions._native_binary",
        lambda: Path("target/debug/queuecumber").resolve(),
    )


def invoke(
    plan: Path,
    event: Path,
    command: str = "test",
) -> subprocess.CompletedProcess:
    return subprocess.run(  # noqa: S603
        [
            Path("target/debug/queuecumber").resolve(),
            "subscriptions",
            command,
            "--plan",
            plan,
            "--input",
            event,
        ],
        capture_output=True,
        env={"PATH": "/nonexistent"},
        timeout=5,
        check=False,
    )


@pytest.mark.parametrize("case", CASES, ids=[c["name"] for c in CASES])
def test_ac28_vectors(
    case: dict,
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.syspath_prepend(str(Path(__file__).with_name("fixtures")))
    events = import_module("resources").events
    event = tmp_path / "event"
    event.write_bytes(encode(case["input"]))
    result = invoke(ROOT / "plan.json", event)
    expected = case["expect"]
    assert result.returncode == (2 if expected["outcome"] == "invalid" else 0)
    assert not result.stderr
    value = json.loads(result.stdout)
    assert encode(value) == encode(events.test(**case["input"]))
    explanation = invoke(ROOT / "plan.json", event, "explain")
    assert explanation.returncode == result.returncode
    assert not explanation.stderr
    summary = json.loads(explanation.stdout)
    assert summary == events.explain(**case["input"])
    assert summary["outcome"] == value["outcome"]
    assert not {"payload", "workflow_id", "signal_id", "run_id"}.intersection(summary)
    if value["outcome"] == "invalid":
        assert value.pop("path") == summary["path"]
        assert value["code"] == summary["code"]
    assert encode(value) == encode(expected)


def test_ac28_explain_invalid_files(tmp_path: Path) -> None:
    event = tmp_path / "input"
    event.write_bytes(b'{"token": "private-value"')
    for plan, code in [(ROOT / "plan.json", 2), (event, 3)]:
        result = invoke(plan, event, "explain")
        assert result.returncode == code
        assert not result.stderr
        assert b"private-value" not in result.stdout
        value = json.loads(result.stdout)
        if code == 2:
            assert value["stage"] == "input"
            assert value["outcome"] == "invalid"
        else:
            assert "outcome" not in value
            assert value["path"] == "plan"


@dataclass
class Entry:
    """A strict float paired with an integer."""

    count: int
    rate: float


@dataclass
class Batch:
    """A list of entries."""

    rows: list[Entry]


@dataclass
class Unsupported:
    """The native path cannot call a factory."""

    items: list[int] = field(default_factory=list)


@pytest.mark.parametrize(
    "row",
    [
        {"count": 3, "rate": 2.0},
        {"count": True, "rate": 1.0},
        {"count": 1, "rate": 2},
        None,
        {},
        {"count": 1, "rate": 2.0, "extra": 0},
    ],
)
def test_ac05_codec(row: object) -> None:
    app = App("demo")

    @app.workflow(name="consume", signals=(Batch, Unsupported))
    async def consume(_ctx: WorkflowContext, key: str) -> str:
        return key

    events = app.subscription("batch", "1", RabbitMQ("batch"))
    events.when(predicate=True).signal(
        Batch,
        signal_id="1",
        workflow_id="x",
        payload=msg.body,
    )
    events.when(predicate=True).signal(
        Batch,
        signal_id="2",
        workflow_id="y",
        payload={"rows": []},
    )
    body = {"rows": [row]}
    output = events.test(body=body, source_id="east")
    try:
        model = typed(Batch, body, decode=True)
    except TypeError, KeyError:
        assert output["outcome"] == "invalid"
    else:
        assert output["signal_id"] == '["east","1"]'
        assert encode(output["payload"]) == encode(model)
    bad = app.subscription("batch", "2", RabbitMQ("batch"))
    bad.when(predicate=True).signal(
        Unsupported,
        signal_id="1",
        workflow_id="x",
        payload=msg.body,
    )
    with pytest.raises(PlanError, match="UnsupportedSignal"):
        bad.export()


def test_ac02_diagnostics(tmp_path: Path) -> None:
    plan = json.loads((ROOT / "plan.json").read_bytes())
    plan["rules"][0]["when"]["op"] = "private-marker"
    file = tmp_path / "plan"
    file.write_bytes(encode(plan))
    result = invoke(file, tmp_path / "unreadable")
    assert result.returncode == 3
    assert b"private-marker" not in result.stdout + result.stderr
    assert "rules[0].when" in json.loads(result.stdout)["path"]


@pytest.mark.parametrize(
    "data",
    [
        b'{"body":0,"body":1}',
        b'{"body":"\xff"}',
        b'{"body":-9223372036854775809}',
        b'{"body":1e9999}',
    ],
)
def test_ac03_invalid_json(tmp_path: Path, data: bytes) -> None:
    file = tmp_path / "message"
    file.write_bytes(data)
    result = invoke(ROOT / "plan.json", file)
    assert result.returncode == 2
    assert json.loads(result.stdout)["code"] == "InvalidJson"


def test_ac02_ac04_checked_projection() -> None:
    """A rejected value inside a selected route cannot become a filter miss."""
    from queuecumber.expressions import if_else, require, required_text

    def declaration(payload):
        app = App("cloud")

        @app.workflow(name="accept", signals=(str,))
        async def accept(ctx: WorkflowContext, _key: str) -> str:
            return await ctx.wait_signal(str)

        events = app.subscription("arrivals", "1", RabbitMQ("ready"))
        events.when(msg.body["kind"] == "arrived").signal(
            str,
            signal_id="id",
            workflow_id="address",
            payload=payload,
        )
        events.when(msg.body["kind"] == "arrived").signal(
            str,
            signal_id="next",
            workflow_id="address",
            payload="wrong",
        )
        return events

    raw = msg.body["value"]
    allowed = msg.body["supported"]
    current = require(if_else(raw.is_string() & (raw != ""), raw, None))
    old = declaration(require(if_else(allowed, current, None)))
    events = declaration(require(required_text(raw), check=allowed))
    fluent = declaration(raw.required_text().require(check=allowed))
    assert old.export() == events.export() == fluent.export()
    base = {"kind": "arrived", "supported": True}
    for bad in [None, "", 0, False, 2, ["a"], {"str": "a"}]:
        actual = events.test(body={**base, "value": bad}, source_id="east")
        assert actual["outcome"] == "invalid"
        assert actual["code"] == "Required"
    assert events.test(body=base, source_id="east")["outcome"] == "invalid"
    body = {**base, "value": " A "}
    assert events.test(body=body, source_id="east")["payload"] == " A "
    for check in [False, "true", None]:
        result = events.test(body={**body, "supported": check}, source_id="east")
        assert result["outcome"] == "invalid"
    assert events.test(body={"kind": "other"}, source_id="east") == {
        "outcome": "ignore",
    }
    guarded = declaration(require(raw.parse_json(), check=allowed))
    result = guarded.test(body={**body, "supported": False}, source_id="east")
    assert result["code"] == "Required"
    explanation = guarded.explain(body={**body, "supported": False}, source_id="east")
    assert explanation["reason"] == "check_failed"
    assert explanation["json_parses"] == 0


def test_ac28_explain_redaction_and_counts() -> None:
    """A diagnostic is a redacted execution summary, including for successful routes."""
    from queuecumber.expressions import if_else

    app = App("cloud")

    @app.workflow(name="accept", signals=(str,))
    async def accept(ctx: WorkflowContext, _key: str) -> str:
        return await ctx.wait_signal(str)

    events = app.subscription("scans", "1", RabbitMQ("ready"))
    marker = "sensitive_value"
    events.when(msg.body["ok"]).signal(
        str,
        workflow_id=marker,
        signal_id=marker,
        payload=if_else(msg.body["wrapped"], msg.body["data"].parse_json(), marker),
    )
    common = {
        "source_id": marker,
        "headers": {"k": [marker]},
        "metadata": {"id": marker},
    }
    for ok, wrapped, data, outcome, parses in [
        (False, True, marker, "ignore", 0),
        (True, False, marker, "signal", 0),
        (True, True, json.dumps(marker), "signal", 1),
        (True, True, marker, "invalid", 1),
    ]:
        body = {"ok": ok, "wrapped": wrapped, "data": data}
        result = events.explain(body=body, **common)
        assert marker not in json.dumps(result)
        assert (
            result["outcome"] == events.test(body=body, **common)["outcome"] == outcome
        )
        assert result["rule"] == (0 if ok else None)
        assert result["stage"] == ("projection" if ok else "predicate")
        assert result["nodes"] == 8
        assert 0 < result["visits"] <= result["nodes"]
        assert result["json_parses"] == parses
        assert result["parsed_bytes"] == len(data.encode()) * parses
        assert result["charged_bytes"] >= result["parsed_bytes"]
        if outcome == "invalid":
            assert result["code"] == "InvalidJson"
            assert result["path"].startswith("rules[0].payload")
    invalid = events.explain(source_id="", body={})
    assert invalid["stage"] == "input"
    assert invalid["visits"] == 0


def test_ac03_ac28_reuse_and_explain_projection() -> None:
    """Reuse a decoded envelope only within a delivery, across selected fields."""
    app = App("cloud")

    @app.workflow(name="accept", signals=(Entry,))
    async def accept(ctx: WorkflowContext, _key: str) -> Entry:
        return await ctx.wait_signal(Entry)

    events = app.subscription("batches", "1", RabbitMQ("ready"))
    inner = msg.body["envelope"].parse_json()
    events.when(inner["ok"]).signal(
        Entry,
        workflow_id=inner["address"],
        signal_id=inner["id"],
        payload={"count": inner["count"].require(), "rate": inner["rate"].require()},
    )
    event = {"ok": True, "id": "a", "address": "demo", "count": 2, "rate": 1.5}
    body = {"envelope": json.dumps(event)}
    report = events.explain(body=body, source_id="east")
    assert report["json_parses"] == 1
    assert report["json_reuses"] == 4
    assert report["parsed_bytes"] == len(body["envelope"].encode())
    del event["rate"]
    failure = events.explain(body={"envelope": json.dumps(event)}, source_id="east")
    assert failure["operator"] == "require"
    assert failure["field"] == "rate"
    assert failure["reason"] == "missing"
    assert failure["stage"] == "projection"
    event["rate"] = None
    failure = events.explain(body={"envelope": json.dumps(event)}, source_id="east")
    assert failure["reason"] == "null"
    failure = events.explain(body={"envelope": "{"}, source_id="east")
    assert failure["operator"] == "parse_json"
    assert failure["code"] == "InvalidJson"


def test_es01_start_projection_and_first_match() -> None:
    app = App("cloud")

    @app.workflow(name="imports.v1", signals=(str,))
    async def consume(_ctx: WorkflowContext, item: int) -> int:
        return item

    events = app.subscription("resources", "2", RabbitMQ("ready"))
    events.when(msg.body["kind"] == "signal").signal(
        str,
        workflow_id="missing",
        signal_id=msg.body["id"],
        payload="hello",
    )
    events.when(predicate=True).start(
        consume,
        event_id=msg.body["id"],
        input=msg.body["value"],
    )
    body = {"kind": "new", "id": "private-event", "value": 4278}
    assert events.test(body=body, source_id="east") == {
        "outcome": "start",
        "workflow": "imports.v1",
        "event_id": "private-event",
        "schema_id": schema_id(int),
        "input": 4278,
    }
    explanation = events.explain(body=body, source_id="east")
    assert explanation["outcome"] == "start"
    assert explanation["rule"] == 1
    assert "private-event" not in str(explanation)
    assert "4278" not in str(explanation)
    assert (
        events.test(body=body | {"kind": "signal"}, source_id="east")["outcome"]
        == "signal"
    )
    for patch in ({"value": True}, {"value": "4278"}, {"id": ""}, {"id": 1}):
        assert events.test(body=body | patch, source_id="east")["outcome"] == "invalid"
    other = App("other").subscription("test", "v1", RabbitMQ("q"))
    with pytest.raises(PlanError, match="workflow"):
        other.when(predicate=True).start(consume, event_id="x", input=1)


def test_es01_journal_projection_contract() -> None:
    from datetime import timedelta

    app = App("cloud")

    @app.workflow(name="consume")
    async def consume(_ctx: WorkflowContext, item: list[str]) -> int:
        return len(item)

    events = app.subscription(
        "resources",
        "2",
        RabbitMQ("q"),
        concurrency=4,
        on_conflict="reject",
    )
    with pytest.raises(PlanError):
        events.when(predicate=True).start(
            consume,
            event_id="e",
            input=[],
            deduplication_ttl=timedelta(microseconds=1),
        )
    events.when(predicate=True).start(
        consume,
        event_id="e",
        input=msg.body,
        deduplication_ttl=timedelta(days=1),
    )
    assert events.export()["rules"][0]["ttl_ms"] == 86400000
    assert events.test(body=["hello"], source_id="east")["outcome"] == "start"
    assert (
        events.test(body=["hello\x00world"], source_id="east")["outcome"] == "invalid"
    )
    with pytest.raises(PlanError):
        app.subscription("excess", "1", RabbitMQ("q", prefetch=1), concurrency=2)
