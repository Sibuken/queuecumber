//! Durable worker contracts. Storage adapters own atomicity, retries and wakeups.
use async_trait::async_trait;
use serde_json::Value;
use std::{io::Result, time::SystemTime};

pub mod journal;
pub use journal::Journal;

/// Separate from Journal so an external business database can deliver
/// intents to any backend implementing durable, idempotent starts.
#[derive(Debug, PartialEq)]
pub enum Delivery {
    Accepted(String),
    Retry(String),
    Review(String),
}

#[async_trait]
pub trait StartTarget: Send + Sync {
    async fn submit(&self, request: &Value) -> Delivery;
}

/// A read authorized by the gateway. The adapter scopes queries to this grant.
#[derive(serde::Deserialize)]
pub struct Projection {
    pub operation: View,
    pub cluster: String,
    pub namespace: String,
    pub tenant: String,
    pub path: Value,
}

#[derive(Clone, Copy, Debug, serde::Deserialize, PartialEq, Eq)]
#[serde(rename_all = "camelCase")]
pub enum View {
    ListWorkers,
    GetDeployment,
    ListQueues,
    ListLimits,
    ListReviews,
    ListAudit,
    ListNotifications,
    ListSchedules,
    GetSchedule,
}

#[async_trait]
pub trait ReadModel: Send + Sync {
    async fn read(&self, request: &Projection) -> Result<Option<Value>>;
}

pub struct Notification {
    pub id: String,
    pub destination: String,
    pub kind: String,
    pub total: i32,
    pub attempt: i32,
}

#[async_trait]
pub trait Notifications: Send + Sync {
    async fn claim(&self, destinations: &[String]) -> Result<Option<Notification>>;
    async fn complete(&self, event: &Notification, delivered: bool) -> Result<()>;
}

/// Optional scale-to-zero support. Only continuous observers maintain a lease.
#[async_trait]
pub trait Demand: Send + Sync {
    /// Return the storage clock at the moment demand was detected.
    async fn poll(
        &self,
        project: &str,
        build: &str,
        continuous: bool,
    ) -> Result<Option<SystemTime>>;
    async fn registered(&self, project: &str, build: &str) -> Result<bool>;
}

/// A source owns the lease, expiry, retry policy and acknowledgement.
#[async_trait]
pub trait IntentSource: Send + Sync {
    async fn status(&self) -> Result<Value>;
    /// None means no work. Some(false) is an attempted but unaccepted delivery.
    async fn forward(&self, target: &dyn StartTarget) -> Result<Option<bool>>;
    /// Wait until new work may be ready or `timeout` elapses.
    async fn wait(&self, timeout: std::time::Duration) {
        tokio::time::sleep(timeout).await;
    }
}

#[derive(serde::Deserialize)]
pub struct LogBatch {
    pub attempt_id: String,
    pub entries: Vec<Value>,
    pub incomplete: bool,
}

#[async_trait]
pub trait LogSink: Send + Sync {
    /// A disabled journal still emits stdout and traces.
    fn stores_logs(&self) -> bool {
        true
    }
    async fn store(&self, batch: &LogBatch) -> Result<()>;
    async fn store_many(&self, batches: &[LogBatch]) -> Result<()> {
        for batch in batches {
            self.store(batch).await?;
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    #[test]
    fn management_reads_require_a_known_operation_and_scope() {
        let mut plan = json!({"cluster":"east","namespace":"cloud","tenant":"shop","path":{}});
        for name in [
            "listWorkers",
            "getDeployment",
            "listQueues",
            "listLimits",
            "listReviews",
            "listAudit",
            "listNotifications",
            "listSchedules",
            "getSchedule",
        ] {
            plan["operation"] = json!(name);
            assert!(serde_json::from_value::<Projection>(plan.clone()).is_ok());
        }
        plan["operation"] = json!("applySchedule");
        assert!(serde_json::from_value::<Projection>(plan.clone()).is_err());
        plan["operation"] = json!("listQueues");
        plan.as_object_mut().unwrap().remove("namespace");
        assert!(serde_json::from_value::<Projection>(plan).is_err());
    }
}

pub mod management;

pub mod backend;
