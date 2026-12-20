"""Typed JSON encoding and stable schema identifiers."""

from __future__ import annotations

import json
from dataclasses import asdict, fields, is_dataclass
from typing import (
    Any,
    get_args,
    get_origin,
    get_type_hints,
)


def encode(value: Any) -> bytes:
    return json.dumps(
        value,
        default=asdict,
        ensure_ascii=False,
        allow_nan=False,
        sort_keys=True,
        separators=(",", ":"),
    ).encode()


def typed(schema: type, value: Any, decode: bool = False) -> Any:
    if get_origin(schema) is list:
        if not isinstance(value, list):
            raise TypeError(schema)
        return [typed(get_args(schema)[0], v, decode) for v in value]
    if is_dataclass(schema):
        if decode and isinstance(value, dict):
            hints = get_type_hints(schema)
            value = schema(**{k: typed(hints[k], v, True) for k, v in value.items()})
        if type(value) is not schema:
            raise TypeError(schema)
        for f in fields(schema):
            typed(get_type_hints(schema)[f.name], getattr(value, f.name))
    elif type(value) is not schema:
        raise TypeError(schema)
    return value


def schema_id(t: type) -> str:
    if get_origin(t) is list:
        return "list[" + schema_id(get_args(t)[0]) + "]"
    return (
        t.__module__
        + "."
        + t.__qualname__
        + (":" + str(get_type_hints(t)) if is_dataclass(t) else "")
    )
