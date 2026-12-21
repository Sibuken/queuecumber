# SPDX-FileCopyrightText: Queuecumber contributors

"""Export trusted Python type metadata."""

import json
import sys
from contextlib import redirect_stdout
from dataclasses import MISSING, fields, is_dataclass
from typing import TYPE_CHECKING, Any, get_args, get_origin, get_type_hints

from queuecumber import schema_id
from queuecumber.settings import application_settings

from .registry import get_app

if TYPE_CHECKING:
    from types import GenericAlias


def schema(t: type | GenericAlias) -> dict[str, Any]:
    """Describe a handler input for the management API."""
    if is_dataclass(t):
        return {
            "type": "object",
            "properties": {k: schema(v) for k, v in get_type_hints(t).items()},
            "additionalProperties": False,
            "required": [
                f.name
                for f in fields(t)
                if f.default is MISSING and f.default_factory is MISSING
            ],
        }
    if get_origin(t) is list:
        return {"type": "array", "items": schema(get_args(t)[0])}
    if not isinstance(t, type):
        raise KeyError(t)
    return {
        "type": {
            int: "integer",
            float: "number",
            str: "string",
            bool: "boolean",
            type(None): "null",
            dict: "object",
        }[t],
    }


def export() -> dict:
    """Describe the configured registry without exposing callable paths."""
    app = get_app()
    handlers = {
        h.name: {
            "kind": h.kind,
            "definition": h.definition,
            "registration": h.registration,
            "version": h.definition["version"],
            "manual": h.name in app.manual_starts,
            "input": schema(h.input),
            "output": schema(h.output),
            "signals": {schema_id(t): schema(t) for t in h.signals},
        }
        for h in app.handlers.values()
    }
    return {
        "build": application_settings().build,
        "handlers": handlers,
        "rates": app.rates,
        "schedules": list(app.schedules.values()),
    }


def main() -> None:
    """Keep application output separate from the machine-readable result."""
    with redirect_stdout(sys.stderr):
        if sys.argv[1:] != ["export"]:
            msg = "Expected export"
            raise SystemExit(msg)
        result = export()
    json.dump(result, sys.stdout, allow_nan=False)


if __name__ == "__main__":
    main()
