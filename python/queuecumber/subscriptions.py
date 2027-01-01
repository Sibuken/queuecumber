# SPDX-FileCopyrightText: Queuecumber contributors

"""Declare native event routes, separate from executable workflow handlers."""

from __future__ import annotations

import json
import re
import subprocess
import sysconfig
from copy import copy
from dataclasses import KW_ONLY, dataclass, field
from datetime import timedelta
from pathlib import Path
from typing import TYPE_CHECKING, Literal

from ._schema import schema
from .codec import encode, schema_id
from .expressions import MAX_PLAN, Encoder

if TYPE_CHECKING:
    from .app import App
    from .settings import SecretStr
    from .workflow import Handler

type InvalidPolicy = Literal["hold", "reject"]
type UnmatchedPolicy = Literal["ack", "hold"]
_NAME = re.compile(r"[A-Za-z0-9_.-]{1,128}")
_MAX_RULES = 64
_MAX_CONCURRENCY = 8
_MAX_TTL = timedelta(days=36500)
_MAX_ID = 1024
_MAX_PORT = 65535
_MAX_VHOST = 255
_MAX_QUEUE = 255
_MAX_PREFETCH = 65535
_UNSET = object()
_PLAN_ERROR = 3


def _native_binary() -> Path:
    """Resolve the wheel's executable in this interpreter's installation."""
    return Path(sysconfig.get_path("scripts")) / "queuecumber"


def valid_id(value: str) -> bool:
    """Check a public definition or instance identifier."""
    return isinstance(value, str) and _NAME.fullmatch(value) is not None


class DefinitionConflict(ValueError):  # noqa: N818
    """A definition is frozen, duplicated, or belongs to another application."""


class PlanError(ValueError):
    """Report a safe location without including an expression or message."""

    def __init__(self, name: str, path: str, code: str = "InvalidPlan") -> None:
        """Identify the definition and rule or manifest field."""
        self.name = name
        self.path = path
        self.code = code
        super().__init__(f"{name} {path} {code}")


@dataclass(frozen=True, slots=True)
class SecretRef:
    """A versioned reference resolved by an authorized worker."""

    id: str
    _: KW_ONLY
    version: str
    provider: str | None = None


@dataclass(frozen=True, slots=True)
class SecretRequest:
    """Trusted assignment passed to a registered connection-time provider."""

    provider: str
    id: str
    version: str
    namespace: str
    tenant: str
    subscription: str
    source_id: str
    host: str
    port: int
    virtual_host: str
    tls_profile: str


@dataclass(frozen=True, slots=True, repr=False)
class Credentials:
    """Ephemeral provider result. Never part of the subscription configuration."""

    username: str
    password: str


class SecretUnavailable(Exception):  # noqa: N818
    """Retry a transient application store outage with the reader's backoff."""


@dataclass(frozen=True, slots=True, repr=False)
class InlineCredentials:
    """Credentials for a specific endpoint and secret version."""

    username: str
    password: SecretStr
    version: str


@dataclass(frozen=True, slots=True)
class RabbitMQ:
    """Read an existing AMQP queue with bounded prefetch."""

    queue: str
    _: KW_ONLY
    codec: Literal["json"] = "json"
    prefetch: int = 8

    @dataclass(frozen=True, slots=True, repr=False)
    class Connection:
        """Public endpoint and credentials, never included in the exported plan."""

        host: str
        _: KW_ONLY
        credentials: SecretRef | InlineCredentials
        port: int = 5671
        virtual_host: str = "/"
        tls_profile: str = "default"

        def authorization_target(self, source_id: str) -> str:
            """Build an allowlist entry from trusted settings without secrets."""
            return encode(_binding(source_id, self)).decode()

    def definition(self, name: str) -> dict:
        """Export the driver capability required by this definition."""
        if self.codec != "json":
            raise PlanError(name, "source.codec")
        if (
            not isinstance(self.queue, str)
            or not 1 <= len(self.queue.encode()) <= _MAX_QUEUE
            or "\x00" in self.queue
        ):
            raise PlanError(name, "source.options.queue")
        if type(self.prefetch) is not int or not 1 <= self.prefetch <= _MAX_PREFETCH:
            raise PlanError(name, "source.options.prefetch")
        return {
            "driver_id": "rabbitmq",
            "settings_version": 1,
            "codec": self.codec,
            "options": {"queue": self.queue, "prefetch": self.prefetch},
        }


def _text(value: object) -> bool:
    return type(value) is str and bool(value) and "\0" not in value


def _binding(source_id: str, conn: RabbitMQ.Connection) -> dict:
    """Build the exact public values checked by the policy and sent to SQL."""
    if not valid_id(source_id) or not isinstance(conn, RabbitMQ.Connection):
        raise InvalidConfiguration
    auth = conn.credentials
    if (
        not isinstance(auth, (SecretRef, InlineCredentials))
        or not all(
            _text(v)
            for v in (conn.host, conn.virtual_host, conn.tls_profile, auth.version)
        )
        or any(c in "/@?#" or c.isspace() for c in conn.host)
        or len(conn.virtual_host.encode()) > _MAX_VHOST
        or type(conn.port) is not int
        or not 1 <= conn.port <= _MAX_PORT
    ):
        raise InvalidConfiguration
    endpoint = {
        "host": conn.host.lower(),
        "port": conn.port,
        "virtual_host": conn.virtual_host,
        "tls_profile": conn.tls_profile,
    }
    if isinstance(auth, SecretRef):
        if not _text(auth.id):
            raise InvalidConfiguration
        credential = {"kind": "ref", "version": auth.version, "id": auth.id}
        if auth.provider is not None:
            if not valid_id(auth.provider):
                raise InvalidConfiguration
            credential["provider"] = auth.provider
    else:
        credential = {"kind": "inline", "version": auth.version}
    return {"id": source_id, "endpoint": endpoint, "credential": credential}


@dataclass(frozen=True, slots=True, eq=False)
class Subscription:
    """An ordered, application-owned set of routes frozen on export."""

    app: App = field(repr=False)
    name: str
    version: str
    source: RabbitMQ
    on_invalid: InvalidPolicy = "hold"
    on_unmatched: UnmatchedPolicy = "ack"
    on_conflict: InvalidPolicy | None = None
    concurrency: int = 1
    _rules: list[tuple[type, dict]] = field(
        default_factory=list,
        init=False,
        repr=False,
    )
    _encoder: Encoder = field(default_factory=Encoder, init=False, repr=False)
    _plan: bytes | None = field(default=None, init=False, repr=False)

    def __post_init__(self) -> None:
        """Validate the safe, static part of the declaration."""
        if not valid_id(self.name):
            label = "subscription"
            raise PlanError(label, "name")
        if not valid_id(self.version):
            raise PlanError(self.name, "version")
        if self.on_invalid not in ("hold", "reject"):
            raise PlanError(self.name, "on_invalid")
        if self.on_unmatched not in ("ack", "hold"):
            raise PlanError(self.name, "on_unmatched")
        if type(self.source) is not RabbitMQ:
            raise PlanError(self.name, "source.driver_id", "UnsupportedDriver")
        self.source.definition(self.name)
        if self.on_conflict not in (None, "hold", "reject"):
            raise PlanError(self.name, "on_conflict")
        if type(self.concurrency) is not int or not 1 <= self.concurrency <= min(
            self.source.prefetch,
            _MAX_CONCURRENCY,
        ):
            raise PlanError(self.name, "concurrency")

    def when(self, predicate: object) -> Route:
        """Begin the next rule in declaration order."""
        return Route(self, predicate)

    def _schema(
        self,
        t: type,
        index: int,
        budget: Encoder,
        *,
        start: bool,
    ) -> tuple[str, dict]:
        try:
            if not start and not any(
                h.kind == "workflow" and t in h.signals
                for h in self.app.handlers.values()
            ):
                raise TypeError  # noqa: TRY301
            shape = schema(t, signal_budget=budget)
            key = schema_id(t)
            if len(key.encode()) > _MAX_ID:
                raise OverflowError  # noqa: TRY301
        except (
            NameError,
            TypeError,
            IndexError,
            KeyError,
            ValueError,
            OverflowError,
        ) as exc:
            code = (
                "LimitExceeded"
                if isinstance(exc, OverflowError)
                else "UnsupportedInput"
                if start
                else "UnsupportedSignal"
            )
            raise PlanError(self.name, f"rules[{index}].schema_id", code) from None
        return key, shape

    def export(self) -> dict:
        """Freeze and return an independent JSON-compatible copy of this IR."""
        if self.app.subscriptions.get((self.name, self.version)) is not self:
            raise DefinitionConflict(self.name)
        if self._plan is not None:
            return json.loads(self._plan)
        if not self._rules:
            raise PlanError(self.name, "rules")
        rules = []
        schemas = {}
        types = {}
        budget = Encoder()
        for index, (t, rule) in enumerate(self._rules):
            start = "start" in rule
            if (t, start) not in types:
                key, shape = self._schema(t, index, budget, start=start)
                if key in schemas and schemas[key] != shape:
                    raise DefinitionConflict(self.name)
                types[t, start] = key
                schemas[key] = shape
            rules.append({**rule, "schema_id": types[t, start]})
        plan = encode(
            {
                "ir_version": 1,
                "name": self.name,
                "version": self.version,
                "source": self.source.definition(self.name),
                "on_invalid": self.on_invalid,
                **({"on_conflict": self.on_conflict} if self.on_conflict else {}),
                **({"concurrency": self.concurrency} if self.concurrency != 1 else {}),
                "on_unmatched": self.on_unmatched,
                "schemas": schemas,
                "rules": rules,
            },
        )
        if len(plan) > MAX_PLAN:
            raise PlanError(self.name, "plan", "LimitExceeded")
        object.__setattr__(self, "_plan", plan)
        return json.loads(plan)

    def test(
        self,
        *,
        body: object,
        source_id: str,
        metadata: dict | None = None,
        headers: dict | None = None,
        routing_key: str = "",
    ) -> dict:
        """Run one offline projection through the installed native binary."""
        return self._evaluate(
            "test",
            body,
            source_id,
            metadata=metadata,
            headers=headers,
            routing_key=routing_key,
        )

    def explain(
        self,
        *,
        body: object,
        source_id: str,
        metadata: dict | None = None,
        headers: dict | None = None,
        routing_key: str = "",
    ) -> dict:
        """Report offline rule selection and evaluation costs without event values."""
        return self._evaluate(
            "explain",
            body,
            source_id,
            metadata=metadata,
            headers=headers,
            routing_key=routing_key,
        )

    def _evaluate(  # noqa: PLR0913 - Both public methods accept the same input.
        self,
        command: Literal["test", "explain"],
        body: object,
        source_id: str,
        *,
        metadata: dict | None,
        headers: dict | None,
        routing_key: str,
    ) -> dict:
        event = {
            "body": body,
            "source_id": source_id,
            "metadata": metadata or {},
            "headers": headers or {},
            "routing_key": routing_key,
        }
        result = subprocess.run(  # noqa: S603 - Fixed command from this installation.
            [_native_binary(), "subscriptions", command, "--plan", "-", "--input", "-"],
            input=encode(self.export()) + b"\n" + encode(event),
            capture_output=True,
            check=False,
            timeout=10,
        )
        if result.returncode not in (0, 2, 3):
            raise PlanError(self.name, "binary", "EngineUnavailable")
        data = json.loads(result.stdout)
        if result.returncode == _PLAN_ERROR:
            raise PlanError(self.name, data["path"], data["code"])
        return data

    def add_rule(  # noqa: PLR0913
        self,
        predicate: object,
        signal: type,
        *,
        signal_id: object,
        payload: object,
        run_id: object,
        workflow_id: object,
        expected_run_id: object,
    ) -> Subscription:
        """Validate and snapshot one declaration with the remaining plan budget."""
        n = len(self._rules)
        if (run_id is _UNSET) == (workflow_id is _UNSET) or (
            run_id is not _UNSET and expected_run_id is not _UNSET
        ):
            raise PlanError(self.name, f"rules[{n}].target")
        return self._add_rule(
            predicate,
            signal,
            expressions={"signal_id": signal_id, "payload": payload},
            address={
                "run_id": run_id,
                "workflow_id": workflow_id,
                "expected_run_id": expected_run_id,
            },
        )

    def add_start(
        self,
        predicate: object,
        workflow: Handler,
        event_id: object,
        projection: object,
        ttl: timedelta | None,
    ) -> Subscription:
        """Validate a fixed workflow target before encoding its input."""
        from .workflow import Handler  # noqa: PLC0415

        if (
            not isinstance(workflow, Handler)
            or workflow.kind != "workflow"
            or self.app.handlers.get(workflow.name) is not workflow
            or workflow.deduplication_key is not None
        ):
            raise PlanError(
                self.name,
                f"rules[{len(self._rules)}].workflow",
                "UnsupportedWorkflow",
            )
        ttl_ms = None
        if ttl is not None:
            unit = timedelta(milliseconds=1)
            if (
                not isinstance(ttl, timedelta)
                or not unit <= ttl <= _MAX_TTL
                or ttl % unit
            ):
                raise PlanError(self.name, "deduplication_ttl")
            ttl_ms = ttl // unit
        if any(
            rule.get("start") == workflow.name and rule.get("ttl_ms") != ttl_ms
            for _, rule in self._rules
        ):
            raise PlanError(self.name, "deduplication_ttl", "InconsistentTTL")
        return self._add_rule(
            predicate,
            workflow.input,
            ttl_ms=ttl_ms,
            workflow=workflow.name,
            expressions={"event_id": event_id, "input": projection},
        )

    def _add_rule(  # noqa: PLR0913 - shared expression budget
        self,
        predicate: object,
        model: type,
        *,
        workflow: str | None = None,
        ttl_ms: int | None = None,
        expressions: dict[str, object],
        address: dict[str, object] | None = None,
    ) -> Subscription:
        """Snapshot either action within the same expression budget."""
        if self._plan is not None:
            raise DefinitionConflict(self.name)
        n = len(self._rules)
        if n >= _MAX_RULES:
            raise PlanError(self.name, "rules", "LimitExceeded")
        encoder = copy(self._encoder)

        def node(key: str, value: object) -> dict:
            try:
                return encoder.node(value)
            except (TypeError, ValueError, OverflowError) as exc:
                code = (
                    "LimitExceeded"
                    if isinstance(exc, OverflowError)
                    else "InvalidExpression"
                )
                raise PlanError(self.name, f"rules[{n}].{key}", code) from None

        rule: dict = {"when": node("when", predicate)}
        if workflow is not None:
            rule["start"] = workflow
            if ttl_ms is not None:
                rule["ttl_ms"] = ttl_ms
        else:
            rule["target"] = {
                k: node(f"target.{k}", v)
                for k, v in (address or {}).items()
                if v is not _UNSET
            }
        rule.update({key: node(key, value) for key, value in expressions.items()})
        self._rules.append((model, rule))
        object.__setattr__(self, "_encoder", encoder)
        return self


@dataclass(frozen=True, slots=True, eq=False)
class Route:
    """A predicate awaiting one terminal action."""

    subscription: Subscription
    predicate: object

    def signal(  # noqa: PLR0913
        self,
        signal: type,
        *,
        signal_id: object,
        payload: object,
        run_id: object = _UNSET,
        workflow_id: object = _UNSET,
        expected_run_id: object = _UNSET,
    ) -> Subscription:
        """Add a direct or workflow-addressed signal, optionally guarded."""
        return self.subscription.add_rule(
            self.predicate,
            signal,
            signal_id=signal_id,
            payload=payload,
            run_id=run_id,
            workflow_id=workflow_id,
            expected_run_id=expected_run_id,
        )

    def start(
        self,
        workflow: Handler,
        *,
        event_id: object,
        input: object,  # noqa: A002 - matches the workflow input in the catalog.
        deduplication_ttl: timedelta | None = None,
    ) -> Subscription:
        """Start the registered workflow once per source event."""
        return self.subscription.add_start(
            self.predicate,
            workflow,
            event_id,
            input,
            deduplication_ttl,
        )


@dataclass(frozen=True, slots=True)
class ValidationReport:
    """Snapshot of journal capability and placement, without live broker I/O."""

    published: bool
    binding: bool
    secret_version: bool
    targets: bool
    available: bool

    @property
    def ready(self) -> bool:
        """At least one compatible worker has a slot for this instance."""
        return self.available


class StaleGeneration(ValueError):  # noqa: N818
    """An external generation is absent or stale."""


class GenerationConflict(ValueError):  # noqa: N818
    """A generation was reused for a different configuration."""


class RevisionConflict(ValueError):  # noqa: N818
    """The optimistic concurrency guard failed."""


class RequestConflict(ValueError):  # noqa: N818
    """A request UUID was reused for another operation."""


class InvalidState(ValueError):  # noqa: N818
    """The transition is not available in the current state."""


class ReaderFailed(RuntimeError):  # noqa: N818
    """A reader entered a terminal failure while applying the requested revision."""

    def __init__(self, error_kind: str | None) -> None:
        """Keep only the journal's bounded error category."""
        self.error_kind = (
            error_kind
            if error_kind and re.fullmatch(r"[a-zA-Z_]{1,40}", error_kind)
            else "unknown"
        )
        super().__init__(self.error_kind)


class NotFound(ValueError):  # noqa: N818
    """The instance is missing or inaccessible."""


class InvalidConfiguration(ValueError):  # noqa: N818
    """The supplied configuration is invalid."""


class InvalidCursor(ValueError):  # noqa: N818
    """The cursor does not match this scope and filter."""


class UnknownDefinition(ValueError):  # noqa: N818
    """The active deployment does not publish this plan."""


@dataclass(frozen=True, slots=True)
class Instance:
    """One desired member of a sync request."""

    id: str
    connection: RabbitMQ.Connection
    metadata: dict | None = None
    generation: int | None = None
    expected_revision: int | None = None


@dataclass(frozen=True, slots=True)
class MutationResult:
    """Committed management result, independent of broker readiness."""

    id: str
    revision: int
    generation: int | None
    changed: bool
    desired_state: str
    set_revision: int


@dataclass(frozen=True, slots=True)
class SyncResult:
    """Counters from a single atomic sync."""

    created: int
    updated: int
    unchanged: int
    removed: int
    set_revision: int


@dataclass(frozen=True, slots=True)
class SubscriptionStatus:
    """Public state with no endpoint, metadata or secret material."""

    id: str
    name: str
    version: str
    desired_state: str
    state: str
    revision: int
    generation: int | None
    applied_revision: int | None
    updated_at: str
    connected_at: str | None
    reconnects: int
    retry_at: str | None
    error_kind: str | None
    owner: str | None
    epoch: int


@dataclass(frozen=True, slots=True)
class Page:
    """A stable ID-ordered page and its optional continuation."""

    items: tuple[SubscriptionStatus, ...]
    cursor: str | None
    set_revision: int | None
