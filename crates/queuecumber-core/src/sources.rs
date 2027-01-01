//! Source-neutral ownership and flow control. Handles never enter the journal.
use async_trait::async_trait;
use serde::{Deserialize, Serialize};
use serde_json::Value;
use std::{sync::Arc, time::Instant};
use uuid::Uuid;

#[derive(Clone, Copy)]
pub enum Progress {
    Individual,
    OrderedCheckpoint,
}
pub struct SourceDescriptor {
    pub driver_id: &'static str,
    pub settings_version: u32,
    pub options_schema: &'static str,
    pub progress: Progress,
    pub pause: bool,
    pub replay: bool,
    pub grouped: bool,
}
pub struct Assignment {
    pub reader_id: String,
    pub epoch: i64,
    pub connection_generation: u64,
    pub partition_epoch: Option<i64>,
}
pub struct Credits {
    pub messages: usize,
    pub bytes: usize,
}
pub enum ReadScope {
    All,
    Partition(String),
}
pub struct DeliveryHandle {
    pub generation: u64,
    pub native: Box<dyn std::any::Any + Send + Sync>,
}
pub struct Delivery {
    pub body: Vec<u8>,
    pub headers: Value,
    pub routing_key: String,
    pub record_id: Option<String>,
    pub handle: DeliveryHandle,
}
pub enum SourceEvent {
    Ready,
    Delivery(Delivery),
    Assigned(ReadScope),
    Revoking(ReadScope),
    Lost,
    Disconnected,
}
pub enum Disposition {
    Accepted,
    Ignored,
    Retryable,
    Rejected,
    Fenced,
}
#[derive(PartialEq, Eq, Debug)]
pub enum Settlement {
    Confirmed,
    Deferred,
    Lost,
    Unknown,
}
/// Drivers classify transport failures without exposing broker-controlled text.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum SourceError {
    Disconnected,
    Permanent(&'static str),
}
pub type SourceResult<T> = Result<T, SourceError>;
pub struct OpenParams<'a> {
    pub source: &'a Value,
    pub endpoint: &'a Value,
    pub assignment: Assignment,
    pub credits: Credits,
    pub tls_roots: Option<&'a str>,
    pub allow_plain: bool,
}
pub struct Secret {
    pub username: String,
    pub password: String,
}
#[async_trait]
pub trait SourceDriver: Send + Sync {
    fn descriptor(&self) -> SourceDescriptor;
    fn validate(&self, source: &Value, endpoint: &Value) -> SourceResult<()>;
    async fn open(
        &self,
        params: OpenParams<'_>,
        secret: Secret,
        deadline: Instant,
    ) -> SourceResult<Arc<dyn Reader>>;
}

/// Implementations keep transport I/O independent of the caller awaiting next().
#[async_trait]
pub trait Reader: Send + Sync {
    async fn next(&self, budget: Credits) -> SourceResult<SourceEvent>;
    async fn pause(&self, scope: ReadScope) -> SourceResult<()>;
    async fn resume(&self, scope: ReadScope) -> SourceResult<()>;
    async fn settle(&self, token: DeliveryHandle, result: Disposition) -> SourceResult<Settlement>;
    async fn flush(&self, deadline: Instant) -> SourceResult<()>;
    async fn close(&self, deadline: Instant) -> SourceResult<()>;
}

/// Issued by the journal. Delivery data cannot override the trusted scope.
#[derive(Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct OwnershipToken {
    pub namespace: String,
    pub tenant: String,
    pub id: String,
    pub reader_id: String,
    pub incarnation: Uuid,
    pub epoch: i64,
    pub session: Uuid,
    pub session_epoch: i64,
    pub assignment_id: Uuid,
    pub revision: i64,
}

#[derive(Serialize)]
#[serde(untagged)]
pub enum SignalTarget {
    Run {
        run_id: Uuid,
    },
    Workflow {
        workflow_id: String,
        #[serde(skip_serializing_if = "Option::is_none")]
        expected_run_id: Option<Uuid>,
    },
}

#[derive(Serialize)]
#[serde(tag = "outcome", rename_all = "snake_case")]
pub enum EventAction {
    Start {
        workflow: String,
        event_id: String,
        schema_id: String,
        input: Value,
    },
    Signal {
        #[serde(flatten)]
        target: SignalTarget,
        signal_id: String,
        schema_id: String,
        payload: Value,
    },
}

#[derive(Debug, Copy, Clone, PartialEq, Eq)]
pub enum Rejection {
    Invalid,
    Conflict,
    ResourceConflict,
    SchedulingKey,
    Missing,
    Ambiguous,
    RunChanged,
    Denied,
    Unavailable,
}

#[derive(Debug, Copy, Clone, PartialEq, Eq)]
pub enum DispatchOutcome {
    Started(Uuid),
    Duplicate(Uuid),
    Signaled(i64),
    Rejected(Rejection),
    Fenced,
}

#[derive(Debug, Copy, Clone, PartialEq, Eq)]
pub enum DispatchError {
    Unavailable,
    Timeout,
    CommitUnknown,
    InvalidReceipt,
}

#[derive(Clone, Copy)]
pub struct SubscriptionCapabilities {
    pub signals: bool,
    pub starts: bool,
}

#[async_trait]
pub trait SubscriptionStore: Send + Sync {
    /// Wake on registry or ownership changes. The value is the last observed
    /// number of enabled readers awaiting an owner across the journal.
    fn changes(&self) -> tokio::sync::watch::Receiver<u64>;
    async fn control(&self, op: &str, request: &Value) -> std::io::Result<Value>;
    async fn capabilities(&self) -> std::io::Result<SubscriptionCapabilities>;
    /// Check authority and persist the action atomically. Success requires a confirmed commit.
    async fn dispatch(
        &self,
        owner: &OwnershipToken,
        action: &EventAction,
    ) -> Result<DispatchOutcome, DispatchError>;
}

impl std::fmt::Debug for OwnershipToken {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("OwnershipToken(..)")
    }
}

impl std::fmt::Debug for EventAction {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(match self {
            Self::Start { .. } => "Start(..)",
            Self::Signal { .. } => "Signal(..)",
        })
    }
}
