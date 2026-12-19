from google.protobuf.internal import containers as _containers
from google.protobuf.internal import enum_type_wrapper as _enum_type_wrapper
from google.protobuf import descriptor as _descriptor
from google.protobuf import message as _message
from collections.abc import Iterable as _Iterable, Mapping as _Mapping
from typing import ClassVar as _ClassVar, Optional as _Optional, Union as _Union

DESCRIPTOR: _descriptor.FileDescriptor

class Envelope(_message.Message):
    __slots__ = ("protocol_major", "protocol_minor", "correlation_id", "worker_session_id", "executor_id", "register_executor", "registered", "ready", "workflow_activation", "workflow_completion", "activity_task", "activity_completion", "completion_ack", "heartbeat", "cancellation", "drain", "drained", "protocol_error", "permit_request", "permit_reply", "history_page")
    PROTOCOL_MAJOR_FIELD_NUMBER: _ClassVar[int]
    PROTOCOL_MINOR_FIELD_NUMBER: _ClassVar[int]
    CORRELATION_ID_FIELD_NUMBER: _ClassVar[int]
    WORKER_SESSION_ID_FIELD_NUMBER: _ClassVar[int]
    EXECUTOR_ID_FIELD_NUMBER: _ClassVar[int]
    REGISTER_EXECUTOR_FIELD_NUMBER: _ClassVar[int]
    REGISTERED_FIELD_NUMBER: _ClassVar[int]
    READY_FIELD_NUMBER: _ClassVar[int]
    WORKFLOW_ACTIVATION_FIELD_NUMBER: _ClassVar[int]
    WORKFLOW_COMPLETION_FIELD_NUMBER: _ClassVar[int]
    ACTIVITY_TASK_FIELD_NUMBER: _ClassVar[int]
    ACTIVITY_COMPLETION_FIELD_NUMBER: _ClassVar[int]
    COMPLETION_ACK_FIELD_NUMBER: _ClassVar[int]
    HEARTBEAT_FIELD_NUMBER: _ClassVar[int]
    CANCELLATION_FIELD_NUMBER: _ClassVar[int]
    DRAIN_FIELD_NUMBER: _ClassVar[int]
    DRAINED_FIELD_NUMBER: _ClassVar[int]
    PROTOCOL_ERROR_FIELD_NUMBER: _ClassVar[int]
    PERMIT_REQUEST_FIELD_NUMBER: _ClassVar[int]
    PERMIT_REPLY_FIELD_NUMBER: _ClassVar[int]
    HISTORY_PAGE_FIELD_NUMBER: _ClassVar[int]
    protocol_major: int
    protocol_minor: int
    correlation_id: str
    worker_session_id: str
    executor_id: str
    register_executor: RegisterExecutor
    registered: Registered
    ready: Ready
    workflow_activation: WorkflowActivation
    workflow_completion: WorkflowCompletion
    activity_task: ActivityTask
    activity_completion: ActivityCompletion
    completion_ack: CompletionAck
    heartbeat: Heartbeat
    cancellation: Cancellation
    drain: Drain
    drained: Drained
    protocol_error: ProtocolError
    permit_request: PermitRequest
    permit_reply: PermitReply
    history_page: HistoryPage
    def __init__(self, protocol_major: _Optional[int] = ..., protocol_minor: _Optional[int] = ..., correlation_id: _Optional[str] = ..., worker_session_id: _Optional[str] = ..., executor_id: _Optional[str] = ..., register_executor: _Optional[_Union[RegisterExecutor, _Mapping]] = ..., registered: _Optional[_Union[Registered, _Mapping]] = ..., ready: _Optional[_Union[Ready, _Mapping]] = ..., workflow_activation: _Optional[_Union[WorkflowActivation, _Mapping]] = ..., workflow_completion: _Optional[_Union[WorkflowCompletion, _Mapping]] = ..., activity_task: _Optional[_Union[ActivityTask, _Mapping]] = ..., activity_completion: _Optional[_Union[ActivityCompletion, _Mapping]] = ..., completion_ack: _Optional[_Union[CompletionAck, _Mapping]] = ..., heartbeat: _Optional[_Union[Heartbeat, _Mapping]] = ..., cancellation: _Optional[_Union[Cancellation, _Mapping]] = ..., drain: _Optional[_Union[Drain, _Mapping]] = ..., drained: _Optional[_Union[Drained, _Mapping]] = ..., protocol_error: _Optional[_Union[ProtocolError, _Mapping]] = ..., permit_request: _Optional[_Union[PermitRequest, _Mapping]] = ..., permit_reply: _Optional[_Union[PermitReply, _Mapping]] = ..., history_page: _Optional[_Union[HistoryPage, _Mapping]] = ...) -> None: ...

class Empty(_message.Message):
    __slots__ = ()
    def __init__(self) -> None: ...

class SecretFreeRef(_message.Message):
    __slots__ = ("object_id", "size_bytes", "sha256")
    OBJECT_ID_FIELD_NUMBER: _ClassVar[int]
    SIZE_BYTES_FIELD_NUMBER: _ClassVar[int]
    SHA256_FIELD_NUMBER: _ClassVar[int]
    object_id: str
    size_bytes: int
    sha256: bytes
    def __init__(self, object_id: _Optional[str] = ..., size_bytes: _Optional[int] = ..., sha256: _Optional[bytes] = ...) -> None: ...

class Payload(_message.Message):
    __slots__ = ("codec", "schema_id", "inline_data", "blob")
    CODEC_FIELD_NUMBER: _ClassVar[int]
    SCHEMA_ID_FIELD_NUMBER: _ClassVar[int]
    INLINE_DATA_FIELD_NUMBER: _ClassVar[int]
    BLOB_FIELD_NUMBER: _ClassVar[int]
    codec: str
    schema_id: str
    inline_data: bytes
    blob: SecretFreeRef
    def __init__(self, codec: _Optional[str] = ..., schema_id: _Optional[str] = ..., inline_data: _Optional[bytes] = ..., blob: _Optional[_Union[SecretFreeRef, _Mapping]] = ...) -> None: ...

class Failure(_message.Message):
    __slots__ = ("code", "message", "retryable", "details", "sanitized_stack")
    CODE_FIELD_NUMBER: _ClassVar[int]
    MESSAGE_FIELD_NUMBER: _ClassVar[int]
    RETRYABLE_FIELD_NUMBER: _ClassVar[int]
    DETAILS_FIELD_NUMBER: _ClassVar[int]
    SANITIZED_STACK_FIELD_NUMBER: _ClassVar[int]
    code: str
    message: str
    retryable: bool
    details: Payload
    sanitized_stack: str
    def __init__(self, code: _Optional[str] = ..., message: _Optional[str] = ..., retryable: bool = ..., details: _Optional[_Union[Payload, _Mapping]] = ..., sanitized_stack: _Optional[str] = ...) -> None: ...

class SignalDescriptor(_message.Message):
    __slots__ = ("name", "schema_id")
    NAME_FIELD_NUMBER: _ClassVar[int]
    SCHEMA_ID_FIELD_NUMBER: _ClassVar[int]
    name: str
    schema_id: str
    def __init__(self, name: _Optional[str] = ..., schema_id: _Optional[str] = ...) -> None: ...

class Definition(_message.Message):
    __slots__ = ("kind", "name", "input_schema_id", "output_schema_id", "signals", "registration_id")
    class Kind(int, metaclass=_enum_type_wrapper.EnumTypeWrapper):
        __slots__ = ()
        KIND_UNSPECIFIED: _ClassVar[Definition.Kind]
        WORKFLOW: _ClassVar[Definition.Kind]
        ACTIVITY: _ClassVar[Definition.Kind]
        RECONCILE: _ClassVar[Definition.Kind]
    KIND_UNSPECIFIED: Definition.Kind
    WORKFLOW: Definition.Kind
    ACTIVITY: Definition.Kind
    RECONCILE: Definition.Kind
    KIND_FIELD_NUMBER: _ClassVar[int]
    NAME_FIELD_NUMBER: _ClassVar[int]
    INPUT_SCHEMA_ID_FIELD_NUMBER: _ClassVar[int]
    OUTPUT_SCHEMA_ID_FIELD_NUMBER: _ClassVar[int]
    SIGNALS_FIELD_NUMBER: _ClassVar[int]
    REGISTRATION_ID_FIELD_NUMBER: _ClassVar[int]
    kind: Definition.Kind
    name: str
    input_schema_id: str
    output_schema_id: str
    signals: _containers.RepeatedCompositeFieldContainer[SignalDescriptor]
    registration_id: str
    def __init__(self, kind: _Optional[_Union[Definition.Kind, str]] = ..., name: _Optional[str] = ..., input_schema_id: _Optional[str] = ..., output_schema_id: _Optional[str] = ..., signals: _Optional[_Iterable[_Union[SignalDescriptor, _Mapping]]] = ..., registration_id: _Optional[str] = ...) -> None: ...

class RegisterExecutor(_message.Message):
    __slots__ = ("build_id", "pool", "slots", "handlers", "capabilities")
    BUILD_ID_FIELD_NUMBER: _ClassVar[int]
    POOL_FIELD_NUMBER: _ClassVar[int]
    SLOTS_FIELD_NUMBER: _ClassVar[int]
    HANDLERS_FIELD_NUMBER: _ClassVar[int]
    CAPABILITIES_FIELD_NUMBER: _ClassVar[int]
    build_id: str
    pool: str
    slots: int
    handlers: _containers.RepeatedCompositeFieldContainer[Definition]
    capabilities: _containers.RepeatedScalarFieldContainer[str]
    def __init__(self, build_id: _Optional[str] = ..., pool: _Optional[str] = ..., slots: _Optional[int] = ..., handlers: _Optional[_Iterable[_Union[Definition, _Mapping]]] = ..., capabilities: _Optional[_Iterable[str]] = ...) -> None: ...

class Registered(_message.Message):
    __slots__ = ("max_frame_bytes", "heartbeat_interval_ms", "capabilities")
    MAX_FRAME_BYTES_FIELD_NUMBER: _ClassVar[int]
    HEARTBEAT_INTERVAL_MS_FIELD_NUMBER: _ClassVar[int]
    CAPABILITIES_FIELD_NUMBER: _ClassVar[int]
    max_frame_bytes: int
    heartbeat_interval_ms: int
    capabilities: _containers.RepeatedScalarFieldContainer[str]
    def __init__(self, max_frame_bytes: _Optional[int] = ..., heartbeat_interval_ms: _Optional[int] = ..., capabilities: _Optional[_Iterable[str]] = ...) -> None: ...

class Ready(_message.Message):
    __slots__ = ("slots",)
    SLOTS_FIELD_NUMBER: _ClassVar[int]
    slots: int
    def __init__(self, slots: _Optional[int] = ...) -> None: ...

class Token(_message.Message):
    __slots__ = ("namespace", "tenant_id", "run_id", "command_id", "attempt_id", "epoch", "step_id")
    NAMESPACE_FIELD_NUMBER: _ClassVar[int]
    TENANT_ID_FIELD_NUMBER: _ClassVar[int]
    RUN_ID_FIELD_NUMBER: _ClassVar[int]
    COMMAND_ID_FIELD_NUMBER: _ClassVar[int]
    ATTEMPT_ID_FIELD_NUMBER: _ClassVar[int]
    EPOCH_FIELD_NUMBER: _ClassVar[int]
    STEP_ID_FIELD_NUMBER: _ClassVar[int]
    namespace: str
    tenant_id: str
    run_id: str
    command_id: str
    attempt_id: str
    epoch: int
    step_id: str
    def __init__(self, namespace: _Optional[str] = ..., tenant_id: _Optional[str] = ..., run_id: _Optional[str] = ..., command_id: _Optional[str] = ..., attempt_id: _Optional[str] = ..., epoch: _Optional[int] = ..., step_id: _Optional[str] = ...) -> None: ...

class Task(_message.Message):
    __slots__ = ("token", "handler", "input", "deadline_unix_ms", "traceparent", "registration_id")
    TOKEN_FIELD_NUMBER: _ClassVar[int]
    HANDLER_FIELD_NUMBER: _ClassVar[int]
    INPUT_FIELD_NUMBER: _ClassVar[int]
    DEADLINE_UNIX_MS_FIELD_NUMBER: _ClassVar[int]
    TRACEPARENT_FIELD_NUMBER: _ClassVar[int]
    REGISTRATION_ID_FIELD_NUMBER: _ClassVar[int]
    token: Token
    handler: str
    input: Payload
    deadline_unix_ms: int
    traceparent: str
    registration_id: str
    def __init__(self, token: _Optional[_Union[Token, _Mapping]] = ..., handler: _Optional[str] = ..., input: _Optional[_Union[Payload, _Mapping]] = ..., deadline_unix_ms: _Optional[int] = ..., traceparent: _Optional[str] = ..., registration_id: _Optional[str] = ...) -> None: ...

class WorkflowActivation(_message.Message):
    __slots__ = ("task", "base_revision", "history", "more_pages")
    TASK_FIELD_NUMBER: _ClassVar[int]
    BASE_REVISION_FIELD_NUMBER: _ClassVar[int]
    HISTORY_FIELD_NUMBER: _ClassVar[int]
    MORE_PAGES_FIELD_NUMBER: _ClassVar[int]
    task: Task
    base_revision: int
    history: _containers.RepeatedCompositeFieldContainer[HistoryEvent]
    more_pages: bool
    def __init__(self, task: _Optional[_Union[Task, _Mapping]] = ..., base_revision: _Optional[int] = ..., history: _Optional[_Iterable[_Union[HistoryEvent, _Mapping]]] = ..., more_pages: bool = ...) -> None: ...

class HistoryPage(_message.Message):
    __slots__ = ("token", "base_revision", "history", "more_pages")
    TOKEN_FIELD_NUMBER: _ClassVar[int]
    BASE_REVISION_FIELD_NUMBER: _ClassVar[int]
    HISTORY_FIELD_NUMBER: _ClassVar[int]
    MORE_PAGES_FIELD_NUMBER: _ClassVar[int]
    token: Token
    base_revision: int
    history: _containers.RepeatedCompositeFieldContainer[HistoryEvent]
    more_pages: bool
    def __init__(self, token: _Optional[_Union[Token, _Mapping]] = ..., base_revision: _Optional[int] = ..., history: _Optional[_Iterable[_Union[HistoryEvent, _Mapping]]] = ..., more_pages: bool = ...) -> None: ...

class HistoryEvent(_message.Message):
    __slots__ = ("seq", "kind", "occurred_at_unix_ms", "step_id", "attempt_id", "child_run_id", "signal_id", "recorded", "value", "failure", "marker")
    SEQ_FIELD_NUMBER: _ClassVar[int]
    KIND_FIELD_NUMBER: _ClassVar[int]
    OCCURRED_AT_UNIX_MS_FIELD_NUMBER: _ClassVar[int]
    STEP_ID_FIELD_NUMBER: _ClassVar[int]
    ATTEMPT_ID_FIELD_NUMBER: _ClassVar[int]
    CHILD_RUN_ID_FIELD_NUMBER: _ClassVar[int]
    SIGNAL_ID_FIELD_NUMBER: _ClassVar[int]
    RECORDED_FIELD_NUMBER: _ClassVar[int]
    VALUE_FIELD_NUMBER: _ClassVar[int]
    FAILURE_FIELD_NUMBER: _ClassVar[int]
    MARKER_FIELD_NUMBER: _ClassVar[int]
    seq: int
    kind: str
    occurred_at_unix_ms: int
    step_id: str
    attempt_id: str
    child_run_id: str
    signal_id: str
    recorded: WorkflowCommand
    value: Payload
    failure: Failure
    marker: Empty
    def __init__(self, seq: _Optional[int] = ..., kind: _Optional[str] = ..., occurred_at_unix_ms: _Optional[int] = ..., step_id: _Optional[str] = ..., attempt_id: _Optional[str] = ..., child_run_id: _Optional[str] = ..., signal_id: _Optional[str] = ..., recorded: _Optional[_Union[WorkflowCommand, _Mapping]] = ..., value: _Optional[_Union[Payload, _Mapping]] = ..., failure: _Optional[_Union[Failure, _Mapping]] = ..., marker: _Optional[_Union[Empty, _Mapping]] = ...) -> None: ...

class Invocation(_message.Message):
    __slots__ = ("handler", "registration_id", "input", "queue", "concurrency_key", "fairness_key", "deduplication_key", "lock_key")
    HANDLER_FIELD_NUMBER: _ClassVar[int]
    REGISTRATION_ID_FIELD_NUMBER: _ClassVar[int]
    INPUT_FIELD_NUMBER: _ClassVar[int]
    QUEUE_FIELD_NUMBER: _ClassVar[int]
    CONCURRENCY_KEY_FIELD_NUMBER: _ClassVar[int]
    FAIRNESS_KEY_FIELD_NUMBER: _ClassVar[int]
    DEDUPLICATION_KEY_FIELD_NUMBER: _ClassVar[int]
    LOCK_KEY_FIELD_NUMBER: _ClassVar[int]
    handler: str
    registration_id: str
    input: Payload
    queue: str
    concurrency_key: str
    fairness_key: str
    deduplication_key: str
    lock_key: str
    def __init__(self, handler: _Optional[str] = ..., registration_id: _Optional[str] = ..., input: _Optional[_Union[Payload, _Mapping]] = ..., queue: _Optional[str] = ..., concurrency_key: _Optional[str] = ..., fairness_key: _Optional[str] = ..., deduplication_key: _Optional[str] = ..., lock_key: _Optional[str] = ...) -> None: ...

class Timer(_message.Message):
    __slots__ = ("delay_ms",)
    DELAY_MS_FIELD_NUMBER: _ClassVar[int]
    delay_ms: int
    def __init__(self, delay_ms: _Optional[int] = ...) -> None: ...

class SignalWait(_message.Message):
    __slots__ = ("signal", "timeout_ms", "unbounded")
    SIGNAL_FIELD_NUMBER: _ClassVar[int]
    TIMEOUT_MS_FIELD_NUMBER: _ClassVar[int]
    UNBOUNDED_FIELD_NUMBER: _ClassVar[int]
    signal: SignalDescriptor
    timeout_ms: int
    unbounded: Empty
    def __init__(self, signal: _Optional[_Union[SignalDescriptor, _Mapping]] = ..., timeout_ms: _Optional[int] = ..., unbounded: _Optional[_Union[Empty, _Mapping]] = ...) -> None: ...

class ChildWait(_message.Message):
    __slots__ = ("start_step_id",)
    START_STEP_ID_FIELD_NUMBER: _ClassVar[int]
    start_step_id: str
    def __init__(self, start_step_id: _Optional[str] = ...) -> None: ...

class Branch(_message.Message):
    __slots__ = ("step_id", "activity", "child")
    STEP_ID_FIELD_NUMBER: _ClassVar[int]
    ACTIVITY_FIELD_NUMBER: _ClassVar[int]
    CHILD_FIELD_NUMBER: _ClassVar[int]
    step_id: str
    activity: Invocation
    child: Invocation
    def __init__(self, step_id: _Optional[str] = ..., activity: _Optional[_Union[Invocation, _Mapping]] = ..., child: _Optional[_Union[Invocation, _Mapping]] = ...) -> None: ...

class Gather(_message.Message):
    __slots__ = ("branches", "concurrency")
    BRANCHES_FIELD_NUMBER: _ClassVar[int]
    CONCURRENCY_FIELD_NUMBER: _ClassVar[int]
    branches: _containers.RepeatedCompositeFieldContainer[Branch]
    concurrency: int
    def __init__(self, branches: _Optional[_Iterable[_Union[Branch, _Mapping]]] = ..., concurrency: _Optional[int] = ...) -> None: ...

class Compensation(_message.Message):
    __slots__ = ("activity", "on_failure")
    class OnFailure(int, metaclass=_enum_type_wrapper.EnumTypeWrapper):
        __slots__ = ()
        ON_FAILURE_UNSPECIFIED: _ClassVar[Compensation.OnFailure]
        STOP: _ClassVar[Compensation.OnFailure]
        CONTINUE: _ClassVar[Compensation.OnFailure]
    ON_FAILURE_UNSPECIFIED: Compensation.OnFailure
    STOP: Compensation.OnFailure
    CONTINUE: Compensation.OnFailure
    ACTIVITY_FIELD_NUMBER: _ClassVar[int]
    ON_FAILURE_FIELD_NUMBER: _ClassVar[int]
    activity: Invocation
    on_failure: Compensation.OnFailure
    def __init__(self, activity: _Optional[_Union[Invocation, _Mapping]] = ..., on_failure: _Optional[_Union[Compensation.OnFailure, str]] = ...) -> None: ...

class WorkflowCommand(_message.Message):
    __slots__ = ("step_id", "schedule_activity", "start_child", "sleep", "wait_signal", "wait_child", "gather", "defer_compensation", "compensate", "read_clock")
    STEP_ID_FIELD_NUMBER: _ClassVar[int]
    SCHEDULE_ACTIVITY_FIELD_NUMBER: _ClassVar[int]
    START_CHILD_FIELD_NUMBER: _ClassVar[int]
    SLEEP_FIELD_NUMBER: _ClassVar[int]
    WAIT_SIGNAL_FIELD_NUMBER: _ClassVar[int]
    WAIT_CHILD_FIELD_NUMBER: _ClassVar[int]
    GATHER_FIELD_NUMBER: _ClassVar[int]
    DEFER_COMPENSATION_FIELD_NUMBER: _ClassVar[int]
    COMPENSATE_FIELD_NUMBER: _ClassVar[int]
    READ_CLOCK_FIELD_NUMBER: _ClassVar[int]
    step_id: str
    schedule_activity: Invocation
    start_child: Invocation
    sleep: Timer
    wait_signal: SignalWait
    wait_child: ChildWait
    gather: Gather
    defer_compensation: Compensation
    compensate: Empty
    read_clock: Empty
    def __init__(self, step_id: _Optional[str] = ..., schedule_activity: _Optional[_Union[Invocation, _Mapping]] = ..., start_child: _Optional[_Union[Invocation, _Mapping]] = ..., sleep: _Optional[_Union[Timer, _Mapping]] = ..., wait_signal: _Optional[_Union[SignalWait, _Mapping]] = ..., wait_child: _Optional[_Union[ChildWait, _Mapping]] = ..., gather: _Optional[_Union[Gather, _Mapping]] = ..., defer_compensation: _Optional[_Union[Compensation, _Mapping]] = ..., compensate: _Optional[_Union[Empty, _Mapping]] = ..., read_clock: _Optional[_Union[Empty, _Mapping]] = ...) -> None: ...

class Divergence(_message.Message):
    __slots__ = ("seq", "expected", "actual", "location")
    SEQ_FIELD_NUMBER: _ClassVar[int]
    EXPECTED_FIELD_NUMBER: _ClassVar[int]
    ACTUAL_FIELD_NUMBER: _ClassVar[int]
    LOCATION_FIELD_NUMBER: _ClassVar[int]
    seq: int
    expected: str
    actual: str
    location: str
    def __init__(self, seq: _Optional[int] = ..., expected: _Optional[str] = ..., actual: _Optional[str] = ..., location: _Optional[str] = ...) -> None: ...

class WorkflowCompletion(_message.Message):
    __slots__ = ("token", "base_revision", "commands", "waiting", "success", "failure", "non_deterministic", "continue_as_new")
    TOKEN_FIELD_NUMBER: _ClassVar[int]
    BASE_REVISION_FIELD_NUMBER: _ClassVar[int]
    COMMANDS_FIELD_NUMBER: _ClassVar[int]
    WAITING_FIELD_NUMBER: _ClassVar[int]
    SUCCESS_FIELD_NUMBER: _ClassVar[int]
    FAILURE_FIELD_NUMBER: _ClassVar[int]
    NON_DETERMINISTIC_FIELD_NUMBER: _ClassVar[int]
    CONTINUE_AS_NEW_FIELD_NUMBER: _ClassVar[int]
    token: Token
    base_revision: int
    commands: _containers.RepeatedCompositeFieldContainer[WorkflowCommand]
    waiting: Empty
    success: Payload
    failure: Failure
    non_deterministic: Divergence
    continue_as_new: Payload
    def __init__(self, token: _Optional[_Union[Token, _Mapping]] = ..., base_revision: _Optional[int] = ..., commands: _Optional[_Iterable[_Union[WorkflowCommand, _Mapping]]] = ..., waiting: _Optional[_Union[Empty, _Mapping]] = ..., success: _Optional[_Union[Payload, _Mapping]] = ..., failure: _Optional[_Union[Failure, _Mapping]] = ..., non_deterministic: _Optional[_Union[Divergence, _Mapping]] = ..., continue_as_new: _Optional[_Union[Payload, _Mapping]] = ...) -> None: ...

class ActivityTask(_message.Message):
    __slots__ = ("task", "effect_id", "attempt_number", "heartbeat_timeout_ms", "cancel_policy", "reconcile")
    TASK_FIELD_NUMBER: _ClassVar[int]
    EFFECT_ID_FIELD_NUMBER: _ClassVar[int]
    ATTEMPT_NUMBER_FIELD_NUMBER: _ClassVar[int]
    HEARTBEAT_TIMEOUT_MS_FIELD_NUMBER: _ClassVar[int]
    CANCEL_POLICY_FIELD_NUMBER: _ClassVar[int]
    RECONCILE_FIELD_NUMBER: _ClassVar[int]
    task: Task
    effect_id: str
    attempt_number: int
    heartbeat_timeout_ms: int
    cancel_policy: str
    reconcile: bool
    def __init__(self, task: _Optional[_Union[Task, _Mapping]] = ..., effect_id: _Optional[str] = ..., attempt_number: _Optional[int] = ..., heartbeat_timeout_ms: _Optional[int] = ..., cancel_policy: _Optional[str] = ..., reconcile: bool = ...) -> None: ...

class ActivityCompletion(_message.Message):
    __slots__ = ("token", "success", "failure", "unknown")
    TOKEN_FIELD_NUMBER: _ClassVar[int]
    SUCCESS_FIELD_NUMBER: _ClassVar[int]
    FAILURE_FIELD_NUMBER: _ClassVar[int]
    UNKNOWN_FIELD_NUMBER: _ClassVar[int]
    token: Token
    success: Payload
    failure: Failure
    unknown: Failure
    def __init__(self, token: _Optional[_Union[Token, _Mapping]] = ..., success: _Optional[_Union[Payload, _Mapping]] = ..., failure: _Optional[_Union[Failure, _Mapping]] = ..., unknown: _Optional[_Union[Failure, _Mapping]] = ...) -> None: ...

class CompletionAck(_message.Message):
    __slots__ = ("token", "status", "revision")
    class Status(int, metaclass=_enum_type_wrapper.EnumTypeWrapper):
        __slots__ = ()
        STATUS_UNSPECIFIED: _ClassVar[CompletionAck.Status]
        COMMITTED: _ClassVar[CompletionAck.Status]
        DUPLICATE: _ClassVar[CompletionAck.Status]
        STALE: _ClassVar[CompletionAck.Status]
        CONFLICT: _ClassVar[CompletionAck.Status]
        REVISION_CONFLICT: _ClassVar[CompletionAck.Status]
    STATUS_UNSPECIFIED: CompletionAck.Status
    COMMITTED: CompletionAck.Status
    DUPLICATE: CompletionAck.Status
    STALE: CompletionAck.Status
    CONFLICT: CompletionAck.Status
    REVISION_CONFLICT: CompletionAck.Status
    TOKEN_FIELD_NUMBER: _ClassVar[int]
    STATUS_FIELD_NUMBER: _ClassVar[int]
    REVISION_FIELD_NUMBER: _ClassVar[int]
    token: Token
    status: CompletionAck.Status
    revision: int
    def __init__(self, token: _Optional[_Union[Token, _Mapping]] = ..., status: _Optional[_Union[CompletionAck.Status, str]] = ..., revision: _Optional[int] = ...) -> None: ...

class Heartbeat(_message.Message):
    __slots__ = ("sequence", "free_slots", "active", "reported_by_handler")
    SEQUENCE_FIELD_NUMBER: _ClassVar[int]
    FREE_SLOTS_FIELD_NUMBER: _ClassVar[int]
    ACTIVE_FIELD_NUMBER: _ClassVar[int]
    REPORTED_BY_HANDLER_FIELD_NUMBER: _ClassVar[int]
    sequence: int
    free_slots: int
    active: _containers.RepeatedCompositeFieldContainer[Token]
    reported_by_handler: _containers.RepeatedCompositeFieldContainer[Token]
    def __init__(self, sequence: _Optional[int] = ..., free_slots: _Optional[int] = ..., active: _Optional[_Iterable[_Union[Token, _Mapping]]] = ..., reported_by_handler: _Optional[_Iterable[_Union[Token, _Mapping]]] = ...) -> None: ...

class Cancellation(_message.Message):
    __slots__ = ("token", "reason", "deadline_unix_ms")
    TOKEN_FIELD_NUMBER: _ClassVar[int]
    REASON_FIELD_NUMBER: _ClassVar[int]
    DEADLINE_UNIX_MS_FIELD_NUMBER: _ClassVar[int]
    token: Token
    reason: str
    deadline_unix_ms: int
    def __init__(self, token: _Optional[_Union[Token, _Mapping]] = ..., reason: _Optional[str] = ..., deadline_unix_ms: _Optional[int] = ...) -> None: ...

class Drain(_message.Message):
    __slots__ = ("warn_after_unix_ms",)
    WARN_AFTER_UNIX_MS_FIELD_NUMBER: _ClassVar[int]
    warn_after_unix_ms: int
    def __init__(self, warn_after_unix_ms: _Optional[int] = ...) -> None: ...

class Drained(_message.Message):
    __slots__ = ("teardown_error",)
    TEARDOWN_ERROR_FIELD_NUMBER: _ClassVar[int]
    teardown_error: Failure
    def __init__(self, teardown_error: _Optional[_Union[Failure, _Mapping]] = ...) -> None: ...

class PermitRequest(_message.Message):
    __slots__ = ("token", "policy", "key")
    TOKEN_FIELD_NUMBER: _ClassVar[int]
    POLICY_FIELD_NUMBER: _ClassVar[int]
    KEY_FIELD_NUMBER: _ClassVar[int]
    token: Token
    policy: str
    key: str
    def __init__(self, token: _Optional[_Union[Token, _Mapping]] = ..., policy: _Optional[str] = ..., key: _Optional[str] = ...) -> None: ...

class PermitReply(_message.Message):
    __slots__ = ("token", "granted", "denied")
    TOKEN_FIELD_NUMBER: _ClassVar[int]
    GRANTED_FIELD_NUMBER: _ClassVar[int]
    DENIED_FIELD_NUMBER: _ClassVar[int]
    token: Token
    granted: Empty
    denied: Failure
    def __init__(self, token: _Optional[_Union[Token, _Mapping]] = ..., granted: _Optional[_Union[Empty, _Mapping]] = ..., denied: _Optional[_Union[Failure, _Mapping]] = ...) -> None: ...

class ProtocolError(_message.Message):
    __slots__ = ("code", "message")
    CODE_FIELD_NUMBER: _ClassVar[int]
    MESSAGE_FIELD_NUMBER: _ClassVar[int]
    code: str
    message: str
    def __init__(self, code: _Optional[str] = ..., message: _Optional[str] = ...) -> None: ...
