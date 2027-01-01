# SPDX-FileCopyrightText: Queuecumber contributors

"""AC-106. Check typed payload reconstruction and validation on repeated calls."""

from dataclasses import dataclass, field
from unittest.mock import Mock

import pytest

from queuecumber import codec


@dataclass
class _Line:
    units: int


@dataclass
class _Order:
    lines: list[list[_Line]]
    labels: list[str] = field(default_factory=list)


def test_nested_types_are_resolved_once(monkeypatch: pytest.MonkeyPatch) -> None:
    # Local types keep the cache cold regardless of test order.
    @dataclass
    class Line:
        units: int

    @dataclass
    class Order:
        lines: list[list[Line]]

    resolve = Mock(wraps=codec.get_type_hints)
    monkeypatch.setattr(codec, "get_type_hints", resolve)
    for _ in range(3):
        value = codec.typed(Order, {"lines": [[{"units": 2}]]}, decode=True)
        assert value == Order([[Line(2)]])
        assert codec.typed(Order, value) is value
    assert resolve.call_count == 2


def test_nested_lists_preserve_copies_and_strict_scalar_types() -> None:
    original = [[1, 2]]
    result = codec.typed(list[list[int]], original)
    assert result == original
    assert result is not original
    assert result[0] is not original[0]
    with pytest.raises(TypeError):
        codec.typed(_Order, {"lines": [[{"units": True}]]}, decode=True)
    with pytest.raises(TypeError):
        codec.typed(_Order, {"lines": [{}]}, decode=True)
    with pytest.raises(TypeError):
        codec.typed(_Order, {"lines": [None]}, decode=True)


def test_validate_after_construction() -> None:
    @dataclass
    class Adjusted:
        lines: list[int] = field(default_factory=list)

        def __post_init__(self) -> None:
            self.lines.append(False)

    for payload in ({}, {"lines": [1]}):
        with pytest.raises(TypeError):
            codec.typed(Adjusted, payload, decode=True)


def test_command_snapshot_preserves_json_and_isolation() -> None:
    @dataclass
    class Item:
        units: int
        label: str

    order = _Order([[_Line(2)]])
    before = codec.snapshot(order)
    order.lines[0][0].units = 3
    assert before == {"labels": [], "lines": [[{"units": 2}]]}
    for item in (Item(2, "sku"), Item(2, "β"), Item(2**100, "sku")):
        result = codec.snapshot(item)
        assert isinstance(result, dict)
        assert list(result) == ["label", "units"]
        assert codec.encode(result) == codec.encode(item)
    with pytest.raises(ValueError, match="JSON"):
        codec.snapshot({"quantity": float("nan")})
    with pytest.raises(UnicodeEncodeError):
        codec.snapshot(Item(2, "\ud800"))


def test_journal_numbers_restore_declared_types_only() -> None:
    data = [[10**16, 10**17, 10**18]]
    restored = codec.decode_recorded(list[list[float]], data)
    assert all(type(item) is float for item in restored[0])
    assert restored[0] == [1e16, 1e17, 1e18]
    with pytest.raises(TypeError):
        codec.typed(list[list[float]], data, decode=True)
    for invalid in (True, "1", None):
        with pytest.raises(TypeError):
            codec.decode_recorded(float, invalid)
