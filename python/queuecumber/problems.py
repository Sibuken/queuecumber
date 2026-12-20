# SPDX-FileCopyrightText: Queuecumber contributors

"""Translate failed request preconditions into HTTP errors."""

from typing import TYPE_CHECKING, Any

if TYPE_CHECKING:
    import psycopg

type Database = psycopg.Connection[dict[str, Any]]


class Problem(Exception):  # noqa: N818 - HTTP problem type shared by the API handlers.
    """Represent a rejected management request."""

    def __init__(self, status: int, code: str) -> None:
        """Keep the HTTP status and machine-readable code together."""
        self.status = status
        self.code = code


def require(test: object, status: int = 422, code: str = "INVALID_REQUEST") -> None:
    """Reject a request when its precondition fails."""
    if not test:
        raise Problem(status, code)


def required[T](value: T | None, status: int = 404, code: str = "NOT_FOUND") -> T:
    """Return a required resource or reject the request with its public error."""
    if value is None:
        raise Problem(status, code)
    return value
