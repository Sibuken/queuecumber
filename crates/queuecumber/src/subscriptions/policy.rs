//! Worker-local permissions. Only the public selectors and targets go to PostgreSQL.
use super::{json, valid_name};
use serde::{Deserialize, Serialize};
use serde_json::Value;
use sha2::{Digest, Sha256};
use std::collections::{BTreeMap, BTreeSet};

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
pub(super) struct Policy {
    pub version: Option<i64>,
    #[serde(skip)]
    pub digest: String,
    bindings: Vec<Binding>,
    #[serde(default)]
    pub identities: BTreeMap<String, String>,
}

#[derive(Deserialize, Serialize, Eq, PartialEq, Ord, PartialOrd)]
#[serde(deny_unknown_fields)]
struct Endpoint {
    host: String,
    port: u16,
    virtual_host: String,
    tls_profile: String,
}

#[derive(Deserialize)]
#[serde(untagged)]
pub(super) enum Versions {
    Files(BTreeMap<String, String>),
    Provider(BTreeSet<String>),
}

impl Default for Versions {
    fn default() -> Self {
        Self::Files(BTreeMap::new())
    }
}

impl Versions {
    fn contains(&self, version: &str) -> bool {
        match self {
            Self::Files(files) => files.contains_key(version),
            Self::Provider(labels) => labels.contains(version),
        }
    }

    fn labels(&self) -> Vec<&str> {
        match self {
            Self::Files(files) => files.keys().map(String::as_str).collect(),
            Self::Provider(labels) => labels.iter().map(String::as_str).collect(),
        }
    }
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
pub(super) struct Binding {
    namespace: String,
    tenant: String,
    name: String,
    id: String,
    queue: Option<String>,
    endpoint: Endpoint,
    secret_id: Option<String>,
    #[serde(default)]
    inline: bool,
    #[serde(default)]
    targets: Vec<String>,
    #[serde(default)]
    start_targets: Vec<String>,
    #[serde(default)]
    pub versions: Versions,
    pub provider: Option<String>,
    pub tls_roots: Option<String>,
    #[serde(default)]
    pub allow_plain: bool,
    #[serde(default)]
    pub wait_ms: u64,
}

impl Binding {
    fn queue(&self) -> &str {
        self.queue.as_deref().unwrap_or("default")
    }

    fn valid(&self) -> bool {
        let ep = &self.endpoint;
        valid_name(&self.name)
            && (self.id == "*" || valid_name(&self.id))
            && !self.namespace.is_empty()
            && !self.tenant.is_empty()
            && !self.queue().is_empty()
            && !(self.targets.is_empty() && self.start_targets.is_empty())
            && self
                .targets
                .iter()
                .chain(&self.start_targets)
                .all(|target| !target.is_empty())
            && (self.inline || self.secret_id.is_some())
            && self.secret_id.as_deref() != Some("")
            && !ep.host.is_empty()
            && !ep.host.contains(['/', '@', '?', '#'])
            && !ep.host.chars().any(char::is_whitespace)
            && ep.port > 0
            && !ep.virtual_host.is_empty()
            && ep.virtual_host.len() <= 255
            && !ep.tls_profile.is_empty()
            && (ep.tls_profile != "local" || self.allow_plain)
            && self.tls_roots.as_deref() != Some("")
            && match (&self.provider, &self.versions) {
                (None, Versions::Files(files)) => {
                    files.iter().all(|(v, p)| !v.is_empty() && !p.is_empty())
                }
                (Some(name), Versions::Provider(labels)) => {
                    self.secret_id.is_some()
                        && valid_name(name)
                        && !labels.is_empty()
                        && labels.iter().all(|v| !v.is_empty())
                }
                _ => false,
            }
            && self.wait_ms <= 30_000
    }

    pub fn allows(&self, program: &super::Program) -> bool {
        program.rules.iter().all(|rule| match &rule.action {
            super::Action::Signal { .. } => !self.targets.is_empty(),
            super::Action::Start { workflow } => self.start_targets.contains(workflow),
        })
    }

    fn matches(&self, row: &Value, queue: &str) -> bool {
        let token = &row["token"];
        let config = &row["config"];
        let credential = &config["credential"];
        token["namespace"] == self.namespace
            && token["tenant"] == self.tenant
            && row["name"] == self.name
            && (self.id == "*" || token["id"] == self.id)
            && self.queue() == queue
            && config["endpoint"] == json!(self.endpoint)
            && match credential["kind"].as_str() {
                Some("ref") => {
                    self.secret_id
                        .as_ref()
                        .is_some_and(|s| credential["id"] == *s)
                        && credential["provider"] == json!(self.provider)
                        && credential["version"]
                            .as_str()
                            .is_some_and(|v| self.versions.contains(v))
                }
                Some("inline") => self.inline,
                _ => false,
            }
    }
}

fn hash(value: &Value) -> String {
    use std::fmt::Write;
    let mut hash = String::with_capacity(64);
    for b in Sha256::digest(value.to_string().as_bytes()) {
        write!(hash, "{b:02x}").expect("string write");
    }
    hash
}

impl Policy {
    pub fn parse(bytes: &[u8]) -> Option<Self> {
        let raw = json::parse(bytes, 8, "policy").ok()?;
        let digest = hash(&raw);
        let mut policy: Self = serde_json::from_value(raw).ok()?;
        policy.digest = digest;
        if policy.version.is_some_and(|v| v < 1)
            || (policy.bindings.is_empty() && policy.version.is_none())
            || policy
                .identities
                .iter()
                .any(|(id, path)| id.is_empty() || path.is_empty())
        {
            return None;
        }
        let mut selectors = BTreeSet::new();
        for b in &policy.bindings {
            let key = (
                &b.namespace,
                &b.tenant,
                &b.name,
                &b.id,
                b.queue(),
                &b.endpoint,
            );
            // None denotes the inline channel. A binding can allow both kinds.
            if !b.valid()
                || (b.inline && !selectors.insert((key, None, None)))
                || (b.secret_id.is_some()
                    && !selectors.insert((key, b.secret_id.as_deref(), b.provider.as_deref())))
            {
                return None;
            }
        }
        Some(policy)
    }

    #[cfg(feature = "source-amqp")]
    pub fn providers(&self) -> BTreeSet<&str> {
        self.bindings
            .iter()
            .filter_map(|b| b.provider.as_deref())
            .collect()
    }

    pub fn scopes(&self) -> Vec<Value> {
        self.bindings
            .iter()
            .enumerate()
            .map(|(index, b)| {
                let mut scope = json!({
                    "index": index,
                    "namespace": b.namespace,
                    "tenant": b.tenant,
                    "name": b.name,
                    "id": b.id,
                    "queue": b.queue(),
                    "targets": b.targets,
                    "start_targets": b.start_targets,
                    "endpoint": b.endpoint,
                    "secret_id": b.secret_id,
                    "provider": b.provider,
                    "versions": b.versions.labels(),
                    "inline": b.inline,
                });
                if self.version.is_some() {
                    let identities = b.inline.then_some(&self.identities);
                    scope["local"] =
                        hash(&json!([b.allow_plain, b.tls_roots, b.wait_ms, identities])).into();
                    if let Versions::Files(files) = &b.versions {
                        scope["files"] = files
                            .iter()
                            .map(|(label, path)| (label.clone(), Value::String(hash(&json!(path)))))
                            .collect::<serde_json::Map<String, Value>>()
                            .into();
                    }
                }
                scope
            })
            .collect()
    }

    // PostgreSQL selects the winning rule, then the worker independently checks
    // it against the current assignment before consulting a file or a broker.
    pub fn binding(&self, row: &Value, queue: &str) -> Option<&Binding> {
        let index = usize::try_from(row["binding"].as_u64()?).ok()?;
        self.bindings.get(index).filter(|b| b.matches(row, queue))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn ac26_reject_ambiguous_policy_and_keep_paths_local() {
        let rule = json!({
            "namespace":"cloud", "tenant":"org", "id":"a", "name":"orders",
            "targets":["update"], "secret_id":"one", "versions":{"v1":"/private/login"},
            "tls_roots":"/private/ca",
            "endpoint":{"host":"broker","port":5671,"virtual_host":"/","tls_profile":"default"}
        });
        let parse = |rules: Value| Policy::parse(json!({"bindings":rules}).to_string().as_bytes());
        let mut other = rule.clone();
        other["targets"] = json!(["delete"]);
        assert!(parse(json!([rule, other])).is_none());
        other["id"] = json!("*");
        let policy = parse(json!([rule, other])).unwrap();
        assert!(!json!(policy.scopes()).to_string().contains("/private"));
        let mut row = json!({
            "token": {"namespace":"cloud","tenant":"org","id":"a"},
            "binding":0, "name":"orders", "config":{
                "endpoint":rule["endpoint"],"credential":{"kind":"ref","id":"one","version":"v1"}
            }
        });
        assert!(policy.binding(&row, "default").is_some());
        assert!(policy.binding(&row, "other").is_none());
        assert_eq!(policy.scopes()[0]["versions"], json!(["v1"]));
        row["config"]["credential"]["version"] = json!("v2");
        assert!(policy.binding(&row, "default").is_none());
        row["config"]["credential"]["version"] = json!("v1");
        row["config"]["credential"]["id"] = json!("two");
        assert!(policy.binding(&row, "default").is_none());
        let mut provider = rule.clone();
        provider["provider"] = json!("application");
        assert!(parse(json!([provider])).is_none());
        provider["versions"] = json!(["v1"]);
        let mixed = parse(json!([rule, provider])).unwrap();
        row["config"]["credential"]["id"] = json!("one");
        row["config"]["credential"]["provider"] = json!("application");
        assert!(mixed.binding(&row, "default").is_none());
        row["binding"] = json!(1);
        assert!(mixed.binding(&row, "default").is_some());
        row["config"]["credential"]["version"] = json!("v2");
        assert!(mixed.binding(&row, "default").is_none());
        other["id"] = json!("a");
        other["endpoint"]["tls_profile"] = json!("local");
        assert!(parse(json!([other])).is_none());
    }
}
