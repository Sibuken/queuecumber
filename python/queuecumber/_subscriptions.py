# SPDX-FileCopyrightText: Queuecumber contributors

"""Scoped management of published subscriptions."""

from __future__ import annotations

import asyncio
import json
import math
import random
from typing import TYPE_CHECKING, Protocol, runtime_checkable
from uuid import UUID, uuid4

from . import subscriptions as sub
from .codec import encode
from .settings import SecretStr
from .subscriptions import _binding, _native_binary, _text

if TYPE_CHECKING:
    from collections.abc import Sequence

    from .client import Client

_ERRORS = {
    e.__name__: e
    for e in (
        sub.StaleGeneration,
        sub.GenerationConflict,
        sub.RevisionConflict,
        sub.RequestConflict,
        sub.InvalidState,
        sub.NotFound,
        sub.InvalidConfiguration,
        sub.InvalidCursor,
        sub.UnknownDefinition,
        sub.DefinitionConflict,
    )
}
_MAX_COUNTER = 2**63 - 1
_MAX_ITEMS = 1000
_MAX_METADATA = 8192
_MAX_PAGE = 200


@runtime_checkable
class SubscriptionManagement(Protocol):
    """Optional capability, independent of normal workflow submission."""

    async def subscription_command(self, op: str, request: dict) -> dict: ...


def _number(value: int | None, minimum: int = 0) -> int | None:
    if value is not None and (
        type(value) is not int or not minimum <= value <= _MAX_COUNTER
    ):
        raise sub.InvalidConfiguration
    return value


async def _seal(binding: dict, credentials: sub.InlineCredentials) -> dict:
    if (
        not _text(credentials.username)
        or not isinstance(credentials.password, SecretStr)
        or not _text(credentials.password.get_secret_value())
    ):
        raise sub.InvalidConfiguration
    try:
        proc = await asyncio.create_subprocess_exec(
            _native_binary(),
            "subscriptions",
            "seal",
            stdin=asyncio.subprocess.PIPE,
            stdout=asyncio.subprocess.PIPE,
            stderr=asyncio.subprocess.DEVNULL,
        )
        try:
            async with asyncio.timeout(10):
                out, _ = await proc.communicate(
                    encode(
                        {
                            "binding": binding,
                            "username": credentials.username,
                            "password": credentials.password.get_secret_value(),
                        },
                    ),
                )
        finally:
            if proc.returncode is None:
                proc.kill()
                await proc.wait()
        if proc.returncode == 0:
            return json.loads(out)
    except OSError, ValueError:
        pass
    raise sub.InvalidConfiguration


class SubscriptionClient:
    """Apply management requests under a trusted, explicitly scoped policy."""

    def __init__(self, client: Client) -> None:
        """Reuse the application's backend and positive authorization policy."""
        if not isinstance(client.backend, SubscriptionManagement):
            raise NotImplementedError
        self._backend = client.backend
        self._app = client.app
        self._authorize = client.authorize
        self._namespace = client.namespace
        self._tenant = client.tenant

    def _check(self, op: str, target: str) -> None:
        auth = self._authorize
        if (
            auth is None
            or auth(
                self._namespace,
                self._tenant,
                "subscriptions." + op,
                target,
            )
            is not True
        ):
            if op == "get":
                raise sub.NotFound
            raise PermissionError(op)

    def _check_definition(self, subscription: sub.Subscription) -> None:
        if subscription.app is not self._app:
            raise sub.DefinitionConflict
        self._check("definition", subscription.name + "@" + subscription.version)

    def _definition(self, subscription: sub.Subscription) -> dict:
        self._check_definition(subscription)
        plan = subscription.export()
        signals = {r["schema_id"] for r in plan["rules"] if "signal_id" in r}
        for target in sorted({r["start"] for r in plan["rules"] if "start" in r}):
            self._check("start", target)
        for handler in self._app.handlers.values():
            if handler.kind == "workflow" and any(
                sub.schema_id(t) in signals for t in handler.signals
            ):
                self._check("signal", handler.name)
        return {
            "name": subscription.name,
            "version": subscription.version,
            "plan": plan,
        }

    async def _instance(self, instance: sub.Instance) -> dict:
        key = instance.id
        if not sub.valid_id(key):
            raise sub.InvalidConfiguration
        self._check("upsert", key)
        binding = _binding(key, instance.connection)
        meta = {} if instance.metadata is None else instance.metadata
        if type(meta) is not dict or len(encode(meta)) > _MAX_METADATA:
            raise sub.InvalidConfiguration
        self._check("connection", encode(binding).decode())
        endpoint = binding["endpoint"]
        value = {
            "id": key,
            "generation": _number(instance.generation, 1),
            "expected_revision": _number(instance.expected_revision),
            "config": {
                "endpoint": endpoint,
                "credential": binding["credential"],
                "metadata": meta,
            },
        }
        auth = instance.connection.credentials
        if isinstance(auth, sub.InlineCredentials):
            value["envelope"] = await _seal(
                {
                    "namespace": self._namespace,
                    "tenant": self._tenant,
                    "id": key,
                    "endpoint": endpoint,
                    "version": auth.version,
                },
                auth,
            )
        return value

    async def _execute(self, op: str, **fields: object) -> dict:
        if "request_id" in fields:
            request = fields["request_id"]
            if request is None and op in ("restart", "sync"):
                raise sub.InvalidConfiguration
            fields["request_id"] = str(
                uuid4() if request is None else UUID(str(request)),
            )
        result = await self._backend.subscription_command(
            op,
            {**fields, "namespace": self._namespace, "tenant": self._tenant},
        )
        if "error" in result:
            raise _ERRORS.get(result["error"], sub.InvalidConfiguration)
        return result

    async def validate(
        self,
        id: str,
        *,
        subscription: sub.Subscription,
        connection: sub.RabbitMQ.Connection,
    ) -> sub.ValidationReport:
        """Check placement without resolving secrets or consuming events."""
        if not sub.valid_id(id):
            raise sub.InvalidConfiguration
        self._check("validate", id)
        definition = self._definition(subscription)
        binding = _binding(id, connection)
        self._check("connection", encode(binding).decode())
        result = await self._execute(
            "validate",
            id=id,
            config={
                "endpoint": binding["endpoint"],
                "credential": binding["credential"],
            },
            **definition,
        )
        return sub.ValidationReport(**result)

    async def upsert(
        self,
        id: str,
        *,
        subscription: sub.Subscription,
        connection: sub.RabbitMQ.Connection,
        metadata: dict | None = None,
        generation: int | None = None,
        expected_revision: int | None = None,
        request_id: str | UUID | None = None,
    ) -> sub.MutationResult:
        """Install or replace one reader, preserving an explicit pause."""
        definition = self._definition(subscription)
        instance = await self._instance(
            sub.Instance(id, connection, metadata, generation, expected_revision),
        )
        return sub.MutationResult(
            **await self._execute(
                "upsert",
                request_id=request_id,
                **definition,
                **instance,
            ),
        )

    async def _change(
        self,
        op: str,
        key: str,
        request_id: str | UUID | None,
        revision: int | None,
        generation: int | None = None,
    ) -> sub.MutationResult:
        self._check(op, key)
        return sub.MutationResult(
            **await self._execute(
                op,
                id=key,
                request_id=request_id,
                expected_revision=_number(revision),
                generation=_number(generation, 1),
            ),
        )

    async def pause(
        self,
        id: str,
        *,
        request_id: str | UUID | None = None,
        expected_revision: int | None = None,
    ) -> sub.MutationResult:
        """Pause one managed instance."""
        return await self._change("pause", id, request_id, expected_revision)

    async def resume(
        self,
        id: str,
        *,
        request_id: str | UUID | None = None,
        expected_revision: int | None = None,
    ) -> sub.MutationResult:
        """Resume one managed instance."""
        return await self._change("resume", id, request_id, expected_revision)

    async def restart(
        self,
        id: str,
        *,
        request_id: str | UUID,
        expected_revision: int | None = None,
    ) -> sub.MutationResult:
        """Restart one managed instance."""
        return await self._change("restart", id, request_id, expected_revision)

    async def remove(
        self,
        id: str,
        *,
        request_id: str | UUID | None = None,
        expected_revision: int | None = None,
        generation: int | None = None,
    ) -> sub.MutationResult:
        """Remove one managed instance."""
        return await self._change(
            "remove",
            id,
            request_id,
            expected_revision,
            generation,
        )

    async def get(self, id: str) -> sub.SubscriptionStatus:
        """Read one authorized status."""
        self._check("get", id)
        return sub.SubscriptionStatus(**await self._execute("get", id=id))

    async def wait_running(
        self,
        id: str,
        *,
        revision: int,
        timeout: float,  # noqa: ASYNC109 - Bound the entire readiness wait.
    ) -> sub.SubscriptionStatus:
        """Wait for this exact revision, rechecking access on every read."""
        if (
            _number(revision, 1) is None
            or type(timeout) not in (int, float)
            or not 0 < timeout < math.inf
        ):
            raise sub.InvalidConfiguration
        delay = 0.05
        async with asyncio.timeout(timeout):
            while True:
                status = await self.get(id)
                if status.revision > revision:
                    raise sub.RevisionConflict
                if status.revision == revision:
                    if status.desired_state != "ENABLED":
                        raise sub.InvalidState
                    if status.state == "FAILED":
                        raise sub.ReaderFailed(status.error_kind)
                    if (
                        status.state == "RUNNING"
                        and status.applied_revision == revision
                    ):
                        return status
                # Release the connection between reads and spread concurrent polls.
                await asyncio.sleep(random.uniform(delay / 2, delay))  # noqa: S311
                delay = min(0.5, delay * 2)

    async def list(
        self,
        *,
        subscription: sub.Subscription | None = None,
        state: str | None = None,
        cursor: str | None = None,
        limit: int = 50,
    ) -> sub.Page:
        """Read a page within an authorized scope or definition."""
        if subscription is not None:
            self._check_definition(subscription)
        name = None if subscription is None else subscription.name
        self._check("list", name or "*")
        if type(limit) is not int or not 1 <= limit <= _MAX_PAGE:
            raise sub.InvalidConfiguration
        # Fetch only the remaining slots. A returned cursor then always ends
        # on a visible row, even when individual IDs have stricter permissions.
        values = []
        while True:
            page = await self._execute(
                "list",
                name=name,
                state=state,
                cursor=cursor,
                limit=limit - len(values),
            )
            for item in page["items"]:
                try:
                    self._check("get", item["id"])
                except sub.NotFound:
                    continue
                values.append(sub.SubscriptionStatus(**item))
            cursor = page["cursor"]
            if cursor is None or len(values) == limit:
                return sub.Page(tuple(values), cursor, page["set_revision"])

    async def sync(
        self,
        *,
        subscription: sub.Subscription,
        instances: Sequence[sub.Instance],
        remove_missing: bool = False,
        expected_set_revision: int | None = None,
        request_id: str | UUID,
    ) -> sub.SyncResult:
        """Atomically reconcile the named set. Deletion requires a complete snapshot."""
        self._check("sync", subscription.name)
        if type(remove_missing) is not bool:
            raise sub.InvalidConfiguration
        if remove_missing:
            self._check("remove_missing", subscription.name)
        if len(instances) > _MAX_ITEMS or len({i.id for i in instances}) != len(
            instances,
        ):
            raise sub.InvalidConfiguration
        definition = self._definition(subscription)
        items = [await self._instance(instance) for instance in instances]
        return sub.SyncResult(
            **await self._execute(
                "sync",
                instances=items,
                request_id=request_id,
                expected_set_revision=_number(expected_set_revision),
                remove_missing=remove_missing,
                **definition,
            ),
        )
