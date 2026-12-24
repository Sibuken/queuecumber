# SPDX-FileCopyrightText: Queuecumber contributors

"""Validate a scoped workflow request before choosing a transaction."""

from __future__ import annotations

import json
from collections.abc import Callable  # noqa: TC003 - Public runtime annotations.
from typing import Any
from uuid import uuid4

from .activity import InputT, T  # noqa: TC001 - Public runtime annotations.
from .app import App  # noqa: TC001 - Public runtime annotations.
from .codec import encode, typed
from .workflow import Handler


class Submission:
    """Bind the application registry, tenant and authorization policy."""

    def __init__(
        self,
        app: App,
        namespace: str,
        tenant_id: str,
        *,
        authorize: Callable[[str, str, str, str], bool] | None = None,
    ) -> None:
        """Create a producer without opening a connection."""
        self.app = app
        self.namespace = namespace
        self.tenant = tenant_id
        self.authorize = authorize

    def check(self, action: str, target: str) -> None:
        """Reject operations outside the caller's authorization scope."""
        if self.authorize and not self.authorize(
            self.namespace,
            self.tenant,
            action,
            target,
        ):
            raise PermissionError(action)

    def start_request(
        self,
        workflow: Handler[InputT, T],
        request: InputT,
        *,
        workflow_id: str | None = None,
        idempotency_key: str | None = None,
        request_ttl: float | None = None,
    ) -> dict[str, Any]:
        """Prepare a validated start command without writing it to storage."""
        if (
            not isinstance(workflow, Handler)
            or workflow.kind != "workflow"
            or self.app.handlers.get(workflow.name) is not workflow
        ):
            msg = "registered workflow required"
            raise TypeError(msg)
        self.check("start", workflow.name)
        data = encode(typed(workflow.input, request))
        if len(data) > 4 << 20:
            msg = "input too large"
            raise ValueError(msg)
        run = str(uuid4())
        j: dict[str, Any] = {
            "namespace": self.namespace,
            "tenant": self.tenant,
            "workflow": workflow.name,
            "registration": workflow.registration,
            "key": idempotency_key or run,
            "run": run,
            "input": json.loads(data),
            "workflow_id": workflow_id,
        }
        if workflow.deduplication_key:
            key = workflow.deduplication_key(request)
            if key is not None:
                j["dedup"] = json.loads(encode(key))
        if request_ttl is not None:
            j["ttl_ms"] = round(request_ttl * 1000)
        return j
