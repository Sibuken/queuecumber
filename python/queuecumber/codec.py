# SPDX-FileCopyrightText: Queuecumber contributors

"""Typed JSON encoding and stable schema identifiers."""

from __future__ import annotations

import json
from dataclasses import asdict, fields, is_dataclass
from functools import lru_cache
from typing import (
    Literal,
    cast,
    get_args,
    get_origin,
    get_type_hints,
)


def encode(value: object) -> bytes:
    """Serialize a payload as compact UTF-8 JSON with stable key ordering."""
    return json.dumps(
        value,
        default=asdict,
        ensure_ascii=False,
        allow_nan=False,
        sort_keys=True,
        separators=(",", ":"),
    ).encode()


_FAST_INT_BITS = 64


def _plain_scalar(value: object) -> bool:
    # Larger integers and non-ASCII strings take the normal JSON validation path.
    return (
        value is None
        or type(value) is bool
        or (type(value) is int and value.bit_length() <= _FAST_INT_BITS)
        or (type(value) is str and value.isascii())
    )


def snapshot(value: object) -> object:
    """Freeze a command input with the same shape and ordering as a JSON round trip."""
    if _plain_scalar(value):
        return value
    if is_dataclass(value) and not isinstance(value, type):
        value = asdict(value)
        if all(_plain_scalar(item) for item in value.values()):
            return dict(sorted(value.items()))
    return json.loads(encode(value))


@lru_cache(maxsize=256)
def _layout(schema: type) -> tuple[dict[str, type], tuple[tuple[str, type], ...]]:
    hints = get_type_hints(schema)
    return hints, tuple((f.name, hints[f.name]) for f in fields(schema))


def _typed_list(
    schema: type,
    value: object,
    *,
    decode: bool | Literal["journal"],
    check_only: bool,
) -> list:
    if not isinstance(value, list):
        raise TypeError(schema)
    item = get_args(schema)[0]
    if check_only:
        for element in value:
            _typed(item, element, decode=False, check_only=True)
        return value
    return [_typed(item, v, decode=decode, check_only=False) for v in value]


def _scalar(schema: type, value: object, *, recorded: bool) -> object:
    # JSONB can write an integral float in decimal form with no decimal point.
    # This conversion is exclusive to reads of already validated records.
    if recorded and schema is float and type(value) is int:
        try:
            return float(value)
        except OverflowError as exc:
            raise TypeError(schema) from exc
    if type(value) is not schema:
        raise TypeError(schema)
    return value


def _typed(
    schema: type,
    value: object,
    *,
    decode: bool | Literal["journal"],
    check_only: bool,
) -> object:
    if schema is str or schema is int or schema is bool or schema is float:
        return _scalar(schema, value, recorded=decode == "journal")
    if get_origin(schema) is list:
        return _typed_list(schema, value, decode=decode, check_only=check_only)
    if is_dataclass(schema):
        hints, attributes = _layout(schema)
        if decode and isinstance(value, dict):
            value = schema(
                **{
                    k: _typed(hints[k], v, decode=decode, check_only=False)
                    for k, v in value.items()
                },
            )
        if type(value) is not schema:
            raise TypeError(schema)
        # Defaults and __post_init__ can change fields after decoding.
        for name, annotation in attributes:
            _typed(annotation, getattr(value, name), decode=False, check_only=True)
    elif type(value) is not schema:
        raise TypeError(schema)
    return value


def typed[T](schema: type[T], value: object, decode: bool = False) -> T:  # noqa: FBT001, FBT002
    """Validate a typed value and optionally reconstruct nested dataclasses."""
    return cast("T", _typed(schema, value, decode=decode, check_only=False))


def decode_recorded[T](schema: type[T], value: object) -> T:
    """Restore a journal value using its registered type, including nested fields."""
    return cast("T", _typed(schema, value, decode="journal", check_only=False))


def schema_id(t: type) -> str:
    """Identify a payload type including its dataclass field annotations."""
    if get_origin(t) is list:
        return "list[" + schema_id(get_args(t)[0]) + "]"
    return (
        t.__module__
        + "."
        + t.__qualname__
        + (":" + str(get_type_hints(t)) if is_dataclass(t) else "")
    )
