# SPDX-FileCopyrightText: Queuecumber contributors

"""Share the workflow catalog's JSON schema with native signal plans."""

from __future__ import annotations

from dataclasses import MISSING, fields, is_dataclass
from typing import TYPE_CHECKING, Any, get_args, get_origin, get_type_hints

if TYPE_CHECKING:
    from types import GenericAlias

    from .expressions import Encoder

_SCALARS = {int: "integer", float: "number", str: "string", bool: "boolean"}


def schema(
    t: type | GenericAlias,
    *,
    signal_budget: Encoder | None = None,
    depth: int = 1,
) -> dict[str, Any]:
    """Describe a type. Native signals require a bounded, closed shape."""
    if signal_budget is not None:
        signal_budget.visit(depth)
    if get_origin(t) is list:
        return {
            "type": "array",
            "items": schema(
                get_args(t)[0],
                signal_budget=signal_budget,
                depth=depth + 1,
            ),
        }
    if not isinstance(t, type):
        raise KeyError(t)
    if not is_dataclass(t):
        if signal_budget is None and t in (dict, type(None)):
            return {"type": "object" if t is dict else "null"}
        return {"type": _SCALARS[t]}

    members = fields(t)
    required = [
        f.name for f in members if f.default is MISSING and f.default_factory is MISSING
    ]
    hints = get_type_hints(t)
    if signal_budget is not None and (
        hasattr(t, "__post_init__")
        or not vars(t)["__dataclass_params__"].init
        or any(not f.init for f in members)
        or len(required) != len(members)
        or hints.keys() != set(required)
    ):
        raise TypeError
    return {
        "type": "object",
        "properties": {
            name: schema(annotation, signal_budget=signal_budget, depth=depth + 1)
            for name, annotation in hints.items()
        },
        "additionalProperties": False,
        "required": required,
    }
