//! One application description feeds the HTTP registry and journal installation.
use queuecumber_core::management::*;
use serde_json::Value;
use std::process::Stdio;
use tokio::{io::AsyncWriteExt, process::Command};

pub async fn invoke(module: &'static str, action: &str, input: &Value) -> Outcome<Value> {
    let mut child = Command::new("python")
        .args(["-m", module, action])
        .env_remove("QUEUECUMBER_API_KEYS")
        .env_remove("QUEUECUMBER_API_KEY")
        .env_remove("QUEUECUMBER_SESSION_SECRET")
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .kill_on_drop(true)
        .spawn()
        .map_err(|_| OFFLINE)?;
    child
        .stdin
        .take()
        .ok_or(OFFLINE)?
        .write_all(input.to_string().as_bytes())
        .await
        .map_err(|_| OFFLINE)?;
    let output = child.wait_with_output().await.map_err(|_| OFFLINE)?;
    require(output.status.success(), OFFLINE)?;
    serde_json::from_slice(&output.stdout).map_err(|_| INTERNAL)
}

pub async fn raw() -> Outcome<Value> {
    let catalog = if let Ok(path) = std::env::var("QUEUECUMBER_CATALOG_FILE") {
        let bytes = tokio::fs::read(path).await.map_err(|_| OFFLINE)?;
        serde_json::from_slice(&bytes).map_err(|_| INTERNAL)?
    } else {
        invoke("queuecumber._runtime.catalog", "export", &Value::Null).await?
    };
    Ok(catalog)
}
pub async fn manifest() -> Outcome<Value> {
    let catalog = raw().await?;
    crate::subscriptions::Registry::default()
        .install(&catalog)
        .map_err(|e| {
            eprintln!("{}", serde_json::json!(e));
            INTERNAL
        })?;
    Ok(catalog)
}
