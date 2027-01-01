# SPDX-FileCopyrightText: Queuecumber contributors

"""Scoped, nonblocking operation recovery. No database imports in the base SDK."""

from __future__ import annotations

import hashlib
from dataclasses import dataclass, field
from datetime import datetime
from enum import StrEnum
from typing import TYPE_CHECKING, Any, Protocol, runtime_checkable
from uuid import UUID

from ._submission import Submission
from .codec import decode_recorded, encode

if TYPE_CHECKING:
    from collections.abc import Collection

    from .backend import Backend


class OperationReadError(RuntimeError):
    """The journal could not establish the answer."""


class ValueState(StrEnum):
    """Availability of a recorded value, independent of its Python truth value."""

    AVAILABLE = "available"
    PENDING = "pending"
    FAILED = "failed"
    UNAVAILABLE = "unavailable"
    MISSING_SCHEMA = "missing_schema"
    DECODE_ERROR = "decode_error"


@dataclass(frozen=True)
class RecordedValue:
    """Only AVAILABLE carries a decoded value, which can itself be None."""

    state: ValueState
    value: object = field(default=None, repr=False)


@dataclass(frozen=True)
class RequestKey:
    """One retained request binding. Expiry does not imply physical removal."""

    workflow: str
    run_id: str
    key: str = field(repr=False)
    expires_at: datetime | None
    expired: bool
    run_available: bool


@dataclass(frozen=True)
class RunSummary:
    """Stable identity and observed state at read time."""

    run_id: str
    workflow: str
    workflow_id: str | None
    status: str
    submitted_at: datetime


@dataclass(frozen=True)
class RunDetails(RunSummary):
    """A single journal snapshot including typed input and outcome."""

    input: RecordedValue
    result: RecordedValue


@dataclass(frozen=True)
class RunPage:
    """One page in descending submission order."""

    runs: tuple[RunSummary, ...]
    next_cursor: str | None


@runtime_checkable
class OperationReader(Protocol):
    """Optional storage capability. Implementations must scope every lookup."""

    async def read_operations(
        self,
        query: str,
        params: dict[str, Any],
        *,
        session: object | None,
    ) -> list[dict[str, Any]]:
        """Read a single statement snapshot using the supplied transaction."""
        ...


def _decode(schema: type | None, value: object) -> RecordedValue:
    if schema is None:
        return RecordedValue(ValueState.MISSING_SCHEMA)
    try:
        return RecordedValue(ValueState.AVAILABLE, decode_recorded(schema, value))
    except Exception:  # noqa: BLE001 - custom constructors can include private input in errors.
        return RecordedValue(ValueState.DECODE_ERROR)


def _uuid(value: str) -> str:
    try:
        return str(UUID(value))
    except ValueError, TypeError, AttributeError:
        pass
    msg = "Invalid run ID"
    raise ValueError(msg)


_MAX_PAGE = 100


def check_result(client: Submission, workflow: str) -> None:
    """Require the same workflow permissions for snapshots and waiting handles."""
    client.check("read_workflow", workflow)
    client.check("read_result", workflow)


class OperationReads(Submission):
    """Read retained decisions without choosing between ambiguous matches."""

    backend: Backend

    async def _operations(
        self,
        query: str,
        session: object | None,
        **filters: object,
    ) -> list[dict[str, Any]]:
        if not isinstance(self.backend, OperationReader):
            msg = "This backend does not support operation reads"
            raise NotImplementedError(msg)
        params = dict(filters, ns=self.namespace, tenant=self.tenant)
        return await self.backend.read_operations(query, params, session=session)

    def _links(self, rows: list[dict[str, Any]]) -> tuple[RequestKey, ...]:
        for row in rows:
            self.check("read_workflow", row["workflow"])
            self.check("read_keys", row["workflow"])
            self.check("read", row["run_id"])
        return tuple(RequestKey(**row) for row in rows)

    async def find_runs_by_key(
        self,
        idempotency_key: str,
        *,
        workflows: Collection[str],
        session: object | None = None,
    ) -> tuple[RequestKey, ...]:
        """Return all retained matches across an explicit set of workflow names."""
        if (
            not isinstance(idempotency_key, str)
            or not idempotency_key
            or isinstance(workflows, (str, bytes))
            or not workflows
        ):
            msg = "Expected a key and a nonempty collection of workflow names"
            raise ValueError(msg)
        names = tuple(workflows)
        if not names or any(not isinstance(n, str) or not n.strip() for n in names):
            msg = "Invalid workflow names"
            raise ValueError(msg)
        allowed = sorted(set(names))
        for name in allowed:
            self.check("read_workflow", name)
            self.check("find_runs", name)
            self.check("read_keys", name)
        return self._links(
            await self._operations("find", session, key=idempotency_key, names=allowed),
        )

    async def get_run_keys(
        self,
        run_id: str,
        *,
        session: object | None = None,
    ) -> tuple[RequestKey, ...]:
        """List every retained client key, including expired aliases."""
        run = _uuid(run_id)
        self.check("read", run)
        self.check("lookup_keys", run)
        return self._links(await self._operations("keys", session, run=run))

    async def get_run_details(
        self,
        run_id: str,
        *,
        session: object | None = None,
    ) -> RunDetails | None:
        """Read without waiting. Return None if the scoped run is absent."""
        run = _uuid(run_id)
        self.check("read", run)
        rows = await self._operations("details", session, run=run)
        if not rows:
            return None
        row = rows[0]
        name = row["workflow"]
        check_result(self, name)
        self.check("read_input", name)
        handler = self.app.handlers.get(name)
        if handler and handler.registration != row["registration"]:
            handler = None
        recorded = _decode(handler.input if handler else None, row["input"])
        if not row["closed"]:
            result = RecordedValue(ValueState.PENDING)
        elif row["status"] != "SUCCEEDED":
            result = RecordedValue(ValueState.FAILED)
        elif not row["has_result"]:
            result = RecordedValue(ValueState.UNAVAILABLE)
        else:
            result = _decode(handler.output if handler else None, row["result"])
        return RunDetails(
            run,
            name,
            row["workflow_id"],
            row["status"],
            row["submitted_at"],
            recorded,
            result,
        )

    def _cursor(self, address: str, submitted: datetime, run: str) -> str:
        # Bind the position to its query. It never grants access to a scope.
        position = f"{submitted.isoformat()}|{run}"
        tag = hashlib.sha256(
            encode([self.namespace, self.tenant, address, position]),
        ).hexdigest()
        return f"{position}|{tag}"

    def _position(self, address: str, cursor: str) -> tuple[datetime, str]:
        try:
            stamp, run, _ = cursor.split("|")
            submitted = datetime.fromisoformat(stamp)
            if (
                submitted.tzinfo
                and self._cursor(address, submitted, _uuid(run)) == cursor
            ):
                return submitted, run
        except ValueError, AttributeError:
            pass
        msg = "Invalid operation cursor"
        raise ValueError(msg)

    async def list_workflow_runs(
        self,
        workflow_id: str,
        *,
        limit: int = 50,
        cursor: str | None = None,
        session: object | None = None,
    ) -> RunPage:
        """Page over both open and closed runs at an exact resource address."""
        if (
            not isinstance(workflow_id, str)
            or not workflow_id
            or type(limit) is not int
            or not 1 <= limit <= _MAX_PAGE
        ):
            msg = "Expected a workflow ID and a page size between 1 and 100"
            raise ValueError(msg)
        self.check("history", workflow_id)
        params: dict[str, Any] = {"address": workflow_id, "size": limit + 1}
        if cursor is not None:
            params["stamp"], params["run"] = self._position(workflow_id, cursor)
        rows = await self._operations("history", session, **params)
        for row in rows:
            self.check("read_workflow", row["workflow"])
            self.check("read", row["run_id"])
        runs = tuple(RunSummary(**r) for r in rows[:limit])
        following = None
        if len(rows) > limit:
            following = self._cursor(
                workflow_id,
                runs[-1].submitted_at,
                runs[-1].run_id,
            )
        return RunPage(runs, following)
