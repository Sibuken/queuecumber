//! A trusted, atomically replaced file supplies local configuration. PostgreSQL
//! authorizes its digest and persists revocations while a replica is offline.
use super::{Policy, Runtime, control};
use crate::subscriptions::json;
use serde_json::Value;
use std::{path::Path, sync::Arc, time::Duration};
use tokio::{io::AsyncReadExt, time::timeout};

pub(super) async fn read(path: &Path) -> Result<Policy, &'static str> {
    let mut bytes = Vec::new();
    tokio::fs::File::open(path)
        .await
        .map_err(|_| "invalid_policy")?
        .take(json::MAX_BODY as u64 + 1)
        .read_to_end(&mut bytes)
        .await
        .map_err(|_| "invalid_policy")?;
    if bytes.len() > json::MAX_BODY {
        return Err("invalid_policy");
    }
    Policy::parse(&bytes).ok_or("invalid_policy")
}

pub(super) async fn check(policy: &Policy) -> Result<(), &'static str> {
    #[cfg(feature = "source-amqp")]
    timeout(
        super::DB,
        crate::subscriptions::credentials::check_providers(policy),
    )
    .await
    .map_err(|_| "provider_unavailable")?
    .map_err(|_| "provider_unavailable")?;
    #[cfg(not(feature = "source-amqp"))]
    let _ = policy;
    Ok(())
}

#[cfg(all(feature = "source-amqp", feature = "postgresql"))]
pub async fn operator(cmd: &str, args: &[String]) -> Value {
    let (replicas, doc) = if cmd == "policy-request" {
        let Some((file, ids)) = args.split_first() else {
            return json!({"ok":false,"error":"usage"});
        };
        let Ok(policy) = read(Path::new(file)).await else {
            return json!({"ok":false,"error":"invalid_policy"});
        };
        let Some(version) = policy.version else {
            return json!({"ok":false,"error":"invalid_policy"});
        };
        if let Err(code) = check(&policy).await {
            return json!({"ok":false,"error":code});
        }
        (
            ids,
            Some(json!({"version":version,"digest":policy.digest,"scopes":policy.scopes()})),
        )
    } else {
        (args, None)
    };
    if replicas.is_empty()
        || replicas
            .iter()
            .any(|id| !crate::subscriptions::valid_name(id))
    {
        return json!({"ok":false,"error":"invalid_replica"});
    }
    let Ok(dsn) = crate::backend::setting("QUEUECUMBER_LISTEN_DSN") else {
        return json!({"ok":false,"error":"operator_dsn_required"});
    };
    match timeout(
        Duration::from_secs(15),
        queuecumber_postgres::policy_command(dsn, replicas, doc),
    )
    .await
    {
        Ok(Ok(reply)) => reply,
        _ => json!({"ok":false,"error":"journal_unavailable"}),
    }
}

pub(super) struct Active {
    pub policy: Arc<Policy>,
    pub confirmed: bool,
    pub uncertain: bool,
}

impl Active {
    pub fn confirmed_digest(&self) -> Option<String> {
        self.confirmed.then(|| self.policy.digest.clone())
    }
}

impl Runtime {
    fn identity(&self, policy: &Policy) -> Value {
        json!({"session":self.session,"replica":self.replica,"version":policy.version,"digest":policy.digest})
    }

    pub(super) async fn confirm(&self, policy: &Policy) -> bool {
        control(&self.store, "policy_confirm", self.identity(policy))
            .await
            .is_ok_and(|v| v["ok"] == true && v["version"].as_i64() == policy.version)
    }

    async fn reject(&self, error: &str) {
        let _ = control(
            &self.store,
            "policy_error",
            json!({
                "session":self.session,"replica":self.replica,"error":error
            }),
        )
        .await;
    }

    // Keep one check in flight across supervisor wakeups. Always wait after
    // the previous attempt, even if a provider took longer than the interval.
    pub(super) async fn candidate(
        &self,
        confirmed: Option<String>,
    ) -> Result<Policy, &'static str> {
        loop {
            tokio::time::sleep(Duration::from_secs(2)).await;
            let policy = timeout(Duration::from_secs(1), read(&self.path))
                .await
                .map_err(|_| "invalid_policy")??;
            if policy.version.is_none() {
                return Err("invalid_policy");
            }
            if confirmed.as_ref() == Some(&policy.digest) {
                continue;
            }
            check(&policy).await?;
            return Ok(policy);
        }
    }

    // Only the supervisor can install or claim. An unknown response suspends
    // discovery until a retry reconciles the journal with a local snapshot.
    pub(super) async fn reload(
        &self,
        active: &mut Active,
        candidate: Result<Policy, &'static str>,
    ) -> bool {
        active.confirmed = false;
        let candidate = match candidate {
            Ok(policy) => policy,
            Err(code) => {
                self.reject(code).await;
                return false;
            }
        };
        let mut req = self.identity(&candidate);
        req["scopes"] = Value::Array(candidate.scopes());
        let Ok(reply) = control(&self.store, "policy_install", req).await else {
            active.uncertain = true;
            return false;
        };
        if reply["ok"] != true || reply["version"].as_i64() != candidate.version {
            return false;
        }
        // The integration lab can discard a real committed response. Retrying
        // must reconcile the same version before publishing any confirmation.
        if std::env::var_os("QC_TEST").is_some()
            && std::env::var_os("QC_SUB_FAULT_DIR")
                .is_some_and(|dir| Path::new(&dir).join("lose_policy_reply").exists())
        {
            active.uncertain = true;
            return false;
        }
        active.uncertain = false;
        active.policy = Arc::new(candidate);
        active.confirmed = self.confirm(&active.policy).await;
        active.confirmed
    }
}
