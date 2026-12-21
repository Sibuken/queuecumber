# SPDX-FileCopyrightText: Queuecumber contributors

"""Run the product guides against the SDK without starting external services."""

import ast
import json
import re
import sys
from pathlib import Path
from types import ModuleType, SimpleNamespace
from unittest.mock import AsyncMock, MagicMock, Mock

import pytest
import yaml

from queuecumber import ActivityContext, Client, TemporaryFailure

ROOT = Path("docs/site/en")


def load_guide(page: str) -> ModuleType:
    """Load Python snippets from a trusted documentation page."""
    path = ROOT / f"{page}.md"
    module = ModuleType(path.stem)
    snippets = re.findall(r"```python\n(.*?)\n```", path.read_text(), re.DOTALL)
    assert snippets, page
    # Repository snippets only.
    exec(compile("\n\n".join(snippets), str(path), "exec"), vars(module))  # noqa: S102
    return module


def test_fenced_examples_parse() -> None:
    for path in ROOT.rglob("*.md"):
        for lang, code in re.findall(
            r"^```(python|yaml)\n(.*?)^```",
            path.read_text(),
            re.MULTILINE | re.DOTALL,
        ):
            if lang == "python":
                compile(code, str(path), "exec", flags=ast.PyCF_ALLOW_TOP_LEVEL_AWAIT)
            else:
                assert isinstance(yaml.safe_load(code), dict), path


async def test_quickstart(capsys: pytest.CaptureFixture[str]) -> None:
    await load_guide("tutorial/quickstart").main()
    assert capsys.readouterr().out.strip() == "READY / BOX-17"


def test_replay_guide() -> None:
    load_guide("guides/testing").test_replay()


async def test_order_and_start_share_session(monkeypatch: pytest.MonkeyPatch) -> None:
    module = load_guide("integrations/sqlalchemy")
    session = MagicMock(spec=module.AsyncSession)
    session.__aenter__.return_value = session
    session.scalar = AsyncMock(return_value=11)
    result = Mock()
    result.scalar_one.return_value = "accepted-run"
    session.execute = AsyncMock(return_value=result)
    monkeypatch.setattr(module, "AsyncSession", Mock(return_value=session))

    assert await module.place(Mock(), "BOX-17", 11) == "accepted-run"
    insert, start = session.execute.await_args_list
    assert insert.args[1] == {"id": "BOX-17", "units": 11}
    request = json.loads(start.args[1]["request"])
    assert request["input"] == "BOX-17"
    assert request["key"] == "pack-BOX-17"
    session.begin.return_value.__aexit__.assert_awaited_once_with(None, None, None)

    session.execute.reset_mock()
    with pytest.raises(ValueError, match="Conflicting quantity"):
        await module.place(Mock(), "BOX-17", 12)
    session.execute.assert_awaited_once()
    assert session.begin.return_value.__aexit__.await_args.args[0] is ValueError


async def test_workload_routing(tmp_path: Path) -> None:
    module = load_guide("guides/pools")
    assert module.read_labels.definition["pool"] == "blocking_io"
    assert module.count.definition["pool"] == "isolated"
    path = tmp_path / "manifest"
    path.write_text("a\na\nb\n")
    labels = await module.read_labels.invoke(None, str(path))
    assert await module.count.invoke(None, labels) == 2
    assert load_guide("deployment/scaling").refresh.definition["concurrency_limit"] == 3


@pytest.fixture
def inventory(monkeypatch: pytest.MonkeyPatch) -> tuple[ModuleType, Mock, AsyncMock]:
    # The SDK does not require the optional Redis driver.
    """Provide an inventory module backed by a mock Redis pool."""
    client = AsyncMock()
    factory = Mock(return_value=client)
    monkeypatch.setenv("REDIS_URL", "redis://inventory")
    monkeypatch.setitem(
        sys.modules,
        "redis.asyncio",
        SimpleNamespace(Redis=SimpleNamespace(from_url=factory)),
    )
    monkeypatch.setitem(
        sys.modules,
        "redis.exceptions",
        SimpleNamespace(ConnectionError=ConnectionError, TimeoutError=TimeoutError),
    )
    module = load_guide("integrations/redis")
    monkeypatch.setitem(sys.modules, "inventory", module)
    return module, factory, client


async def test_inventory_pool_reuse_and_cleanup(
    inventory: tuple[ModuleType, Mock, AsyncMock],
) -> None:
    module, factory, client = inventory
    client.get.side_effect = ["11", "8", None, TimeoutError()]
    async with module.app.resources("async_io") as resource:
        ctx = ActivityContext(resource, "run", "s1", "attempt", "effect", 0)
        read = module.read_stock.invoke
        assert await read(ctx, "BOX-17") == 11
        assert await read(ctx, "BOX-17") == 8
        client.get.assert_awaited_with("stock:BOX-17")
        with pytest.raises(ValueError, match="Missing stock"):
            await read(ctx, "unknown")
        with pytest.raises(TemporaryFailure):
            await read(ctx, "BOX-17")
        client.aclose.assert_not_awaited()
    factory.assert_called_once()
    assert factory.call_args.kwargs["max_connections"] == 4
    client.aclose.assert_awaited_once()


@pytest.mark.usefixtures("inventory")
async def test_schedule_examples(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    module = load_guide("guides/scheduling")
    rules = module.app.schedules
    assert rules["shop.stock"]["interval_ms"] == 300000
    assert rules["shop.morning"]["zone"] == "Europe/Berlin"
    assert rules["shop.morning"]["cron"] == "0 9 * * 1-5"
    client = Client(module.app, "cloud", "shop", Mock())
    send = AsyncMock(return_value=True)
    monkeypatch.setattr(client, "_schedule", send)
    await module.configure(client)
    reminder, audit = [call.kwargs["definition"] for call in send.await_args_list]
    assert reminder["start"]
    assert reminder["interval_ms"] is None
    assert (audit["misfire"], audit["catch_up"], audit["overlap"]) == (
        "CATCH_UP",
        2,
        "PARALLEL",
    )


def test_add_backend_guide() -> None:
    module = load_guide("backend/add")
    assert module.ship.definition["pool"] == "workflow"
    guide = (ROOT / "backend/add.md").read_text()
    fixture = Path("crates/queuecumber-core/tests/one_order.rs").read_text()
    assert f'const HANDLER: &str = "{module.ship.name}";' in fixture
    assert "queuecumber_one_order::OneOrder" in guide
    assert "--no-default-features --features one-order" in guide
    assert "QC_BACKEND_LAB=redis make test-backends" in guide
