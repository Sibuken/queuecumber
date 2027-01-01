# SPDX-FileCopyrightText: Queuecumber contributors

"""Private, one-request pipe between a native reader and its trusted Python app."""

import asyncio
import json
import os
import sys
from pathlib import Path

from queuecumber.subscriptions import (
    Credentials,
    SecretRequest,
    SecretUnavailable,
    _text,
)

from .registry import get_app


async def resolve(request: dict) -> dict:
    """Only registered names can select code. Return no application errors."""
    providers = get_app().secret_providers
    if "check" in request:
        return {"ready": all(name in providers for name in request["check"])}
    ref = SecretRequest(**request)
    result = await providers[ref.provider](ref)
    if not isinstance(result, Credentials) or not all(
        _text(v) for v in (result.username, result.password)
    ):
        raise TypeError
    return {"username": result.username, "password": result.password}


def main() -> None:
    """Keep accidental app output and tracebacks off the reply pipe."""
    with os.fdopen(os.dup(1), "wb") as reply, Path(os.devnull).open("wb") as discard:
        os.dup2(discard.fileno(), 1)
        request = json.load(sys.stdin.buffer)
        try:
            result = asyncio.run(resolve(request))
        except SecretUnavailable:
            result = {"retry": True}
        except Exception:  # noqa: BLE001 - Provider exceptions may contain credentials.
            raise SystemExit(1) from None
        reply.write(json.dumps(result, ensure_ascii=False).encode())


if __name__ == "__main__":
    main()
