# SPDX-FileCopyrightText: Queuecumber contributors

"""Export trusted Python type metadata."""

import json
import sys
from contextlib import redirect_stdout

from queuecumber import schema_id
from queuecumber._schema import schema
from queuecumber.settings import application_settings

from .registry import get_app


def export() -> dict:
    """Describe the configured registry without exposing callable paths."""
    app = get_app()
    plans = []
    for key, definition in app.subscriptions.items():
        if definition.app is not app or key != (definition.name, definition.version):
            from queuecumber.subscriptions import DefinitionConflict  # noqa: PLC0415

            raise DefinitionConflict(definition.name)
        plans.append(definition.export())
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
        **({"subscriptions": plans} if plans else {}),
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
