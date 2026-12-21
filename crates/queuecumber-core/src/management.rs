//! Management operations independent of the HTTP listener and storage driver.
use async_trait::async_trait;
use serde::Serialize;
use serde_json::Value;
use std::collections::BTreeSet;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Failure {
    pub status: u16,
    pub code: &'static str,
}

pub type Outcome<T> = Result<T, Failure>;
pub const fn failure(status: u16, code: &'static str) -> Failure {
    Failure { status, code }
}
pub const MISSING: Failure = failure(404, "NOT_FOUND");
pub const OFFLINE: Failure = failure(503, "UNAVAILABLE");
pub const INVALID: Failure = failure(422, "INVALID_REQUEST");
pub const INTERNAL: Failure = failure(500, "INTERNAL");
pub const DENIED: Failure = failure(403, "FORBIDDEN");
pub const UNAUTHENTICATED: Failure = failure(401, "UNAUTHENTICATED");
pub fn require(test: bool, error: Failure) -> Outcome<()> {
    test.then_some(()).ok_or(error)
}

#[derive(Serialize, serde::Deserialize, Clone, Debug, Eq, PartialEq, Ord, PartialOrd)]
#[serde(deny_unknown_fields)]
pub struct Scope {
    pub cluster: String,
    pub namespace: String,
    pub tenant: String,
}

pub struct Grant {
    pub rights: BTreeSet<String>,
    pub workflows: Vec<String>,
}

#[async_trait]
pub trait ClusterCache: Send + Sync {
    async fn last_sync(&self, cluster: &str, online: bool) -> Outcome<Option<Value>>;
    async fn save_page(&self, user: &str, scope: &Scope, page: &Value) -> Outcome<()>;
    async fn cached_page(&self, user: &str, scope: &Scope) -> Outcome<Option<Value>>;
}

pub struct Operation<'a> {
    pub name: &'a str,
    pub user: &'a str,
    pub scope: &'a Scope,
    pub grant: &'a Grant,
    pub path: &'a Value,
    pub query: &'a Value,
    pub data: &'a Value,
    pub key: Option<&'a str>,
    pub registry: &'a Value,
}
impl Operation<'_> {
    pub fn run(&self) -> Option<&str> {
        self.path["run_id"]
            .as_str()
            .or(self.query["run_id"].as_str())
    }
    pub fn target(&self) -> Option<&str> {
        self.run()
            .or_else(|| {
                ["worker_session_id", "group", "id"]
                    .iter()
                    .find_map(|k| self.path[*k].as_str())
            })
            .or(self.data["id"].as_str())
            .or(self.data["workflow"].as_str())
    }
}

#[async_trait]
pub trait Management: Send + Sync {
    /// Notify once after subscribing, then on each change. Return on disconnect.
    async fn changes(
        &self,
        dsn: &str,
        notify: &mut (dyn FnMut(bool) + Send),
    ) -> std::io::Result<()>;
    /// Trusted module implementing the storage-specific application transaction.
    fn manual_module(&self) -> Option<&'static str> {
        None
    }
    async fn ping(&self) -> Outcome<()>;
    /// Look up an accepted manual start without loading application code.
    async fn start_receipt(
        &self,
        binding: &Value,
        key: &str,
        fingerprint: &[u8],
    ) -> Outcome<Option<Value>>;
    async fn read_page(&self, request: &Operation<'_>) -> Outcome<Value>;
    async fn command(&self, request: &Operation<'_>, fingerprint: &[u8]) -> Outcome<(u16, Value)>;
}

pub trait JournalApi: Management + crate::ReadModel {}
impl<T: Management + crate::ReadModel> JournalApi for T {}

/// Only the closed set of SDK wire types is accepted. An integer cannot
/// masquerade as a float, and dataclass fields without defaults are mandatory.
pub fn validate(schema: &Value, v: &Value) -> Outcome<()> {
    let bad = failure(422, "SCHEMA");
    require(
        match schema["type"].as_str() {
            Some("integer") => v.is_i64() || v.is_u64(),
            Some("number") => v.is_f64(),
            Some("boolean") => v.is_boolean(),
            Some("string") => v.is_string(),
            Some("null") => v.is_null(),
            Some("array") => v
                .as_array()
                .is_some_and(|a| a.iter().all(|i| validate(&schema["items"], i).is_ok())),
            Some("object") if schema["additionalProperties"] == false => {
                let obj = v.as_object().ok_or(bad)?;
                schema["required"]
                    .as_array()
                    .ok_or(bad)?
                    .iter()
                    .all(|k| k.as_str().is_some_and(|key| obj.contains_key(key)))
                    && obj
                        .iter()
                        .all(|(k, x)| validate(&schema["properties"][k], x).is_ok())
            }
            Some("object") => v.is_object(),
            _ => false,
        },
        bad,
    )
}
