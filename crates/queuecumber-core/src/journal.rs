//! Storage-neutral operations used by the worker. Implementations own atomicity,
//! storage time, persistent state and reconnects. JSON is retained for application
//! payloads, handler definitions, history events and workflow decisions.
use crate::LogSink;
use async_trait::async_trait;
use serde::{Deserialize, Serialize};
use serde_json::Value;
use std::{
    collections::BTreeMap,
    io::{Error, ErrorKind, Result},
    time::Duration,
};
use tokio::sync::watch;

#[derive(Clone, Debug, Deserialize)]
pub struct Session {
    pub session: String,
    pub catalog: Value,
}

#[derive(Clone, Copy, Debug)]
pub struct LeasePolicy {
    pub duration: Duration,
    pub renew_after: Duration,
}
impl LeasePolicy {
    pub fn validate(self) -> Result<Self> {
        if self.renew_after.is_zero() || self.renew_after >= self.duration {
            return Err(Error::new(
                ErrorKind::InvalidInput,
                "invalid journal lease policy",
            ));
        }
        Ok(self)
    }
}

#[derive(Debug, Serialize)]
pub struct WorkerInfo {
    pub session: String,
    pub node: String,
    pub build: String,
    pub queue: String,
    pub active: bool,
    pub ready: bool,
    pub slots: BTreeMap<String, usize>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Deserialize)]
#[serde(rename_all = "SCREAMING_SNAKE_CASE")]
pub enum Mode {
    Serving,
    Draining,
    Drained,
}

#[derive(Debug, Deserialize)]
pub struct Scan {
    pub pools: Vec<String>,
    pub delay_ms: u64,
    pub mode: Mode,
    pub generation: u64,
    pub admit: bool,
}

#[derive(Clone, Debug, PartialEq, Eq, Deserialize, Serialize)]
pub struct Token {
    pub namespace: String,
    pub tenant_id: String,
    pub run_id: String,
    pub command_id: String,
    pub attempt_id: String,
    pub epoch: u64,
    pub step_id: String,
}

#[derive(Clone, Debug, PartialEq, Eq, Deserialize, Serialize)]
pub struct Owner {
    pub session: String,
    pub token: Token,
}

#[derive(Clone, Debug, Deserialize)]
pub struct Claim {
    #[serde(flatten)]
    pub owner: Owner,
    pub base: u64,
    pub handler: String,
    pub input: Value,
    pub budget_ms: u64,
    pub deadline: Option<i64>,
    pub previous: Option<String>,
    pub history: Option<Vec<Value>>,
    pub effect: Option<String>,
    pub number: Option<u32>,
    #[serde(default)]
    pub reconcile: bool,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Deserialize, Serialize)]
#[serde(rename_all = "SCREAMING_SNAKE_CASE")]
pub enum FinishStatus {
    Committed,
    Duplicate,
    Stale,
    Conflict,
    RevisionConflict,
}

#[derive(Debug, Deserialize, Serialize)]
pub struct Ack {
    pub status: FinishStatus,
    pub revision: Option<u64>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Permit {
    Granted,
    Denied,
    RetryAfter(Duration),
}

/// Maximum free executors filled by one admission transaction in one pool.
pub const MAX_CLAIM_BATCH: usize = 4;

#[async_trait]
pub trait Journal: LogSink {
    /// Enable subscription discovery only for a worker with a trusted source policy.
    fn subscriptions(&self) -> Option<std::sync::Arc<dyn crate::sources::SubscriptionStore>> {
        None
    }
    /// Append process-local Prometheus samples without performing I/O.
    fn local_metrics(&self, _out: &mut String) {}

    /// The duration must match the expiry actually written by claim and renew.
    fn lease_policy(&self) -> LeasePolicy;
    async fn init(&self) -> Result<Session>;
    /// Register or refresh the session, then return possible work in free
    /// pools and the next retry delay. A scan never leases a command.
    async fn scan(&self, worker: &WorkerInfo, register: bool, free: &[String]) -> Result<Scan>;
    async fn drain(&self, session: &str, generation: u64) -> Result<()>;
    async fn drained(&self, session: &str) -> Result<bool>;

    /// Fence up to `capacity` commands in dispatch order (1..=MAX_CLAIM_BATCH).
    /// Return an empty vector on a miss. Never retry an unknown outcome.
    async fn claim(&self, session: &str, pool: &str, capacity: usize) -> Result<Vec<Claim>>;
    async fn renew(&self, owner: &Owner) -> Result<bool>;
    /// Atomically persist the outcome and any next work. A lost reply can lead to
    /// another call with the same owner, revision and outcome.
    async fn finish(&self, owner: &Owner, base: u64, outcome: &Value) -> Result<Ack>;
    async fn cancel_requested(&self, owner: &Owner) -> Result<bool>;
    async fn permit(
        &self,
        owner: &Owner,
        correlation: &str,
        policy: &str,
        key: &str,
    ) -> Result<Permit>;
    async fn demand(&self, queue: &str, pool: &str, build: &str) -> Result<bool>;
    /// Signal once on subscription and again after each reconnect. The worker
    /// rescans storage even if a notification is lost or duplicated.
    async fn listen(&self, session: &str, wake: watch::Sender<bool>) -> Result<()>;
    /// Drive global maintenance independently of available execution slots.
    /// Providers own coordination and publishing shared journal metrics.
    async fn maintain(&self, _session: &str, _snapshot: watch::Sender<String>) {
        std::future::pending().await
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn renewal_must_precede_storage_expiry() {
        for ms in [0, 100, 101] {
            assert!(
                LeasePolicy {
                    duration: Duration::from_millis(100),
                    renew_after: Duration::from_millis(ms)
                }
                .validate()
                .is_err()
            );
        }
    }
    #[test]
    fn unknown_outcome_is_not_a_success() {
        assert!(serde_json::from_str::<Ack>(r#"{"status":"UNRECOGNIZED"}"#).is_err());
    }
}
