//! The only application-specific boundary. The registry describes Python
//! types. The provider chooses the module that owns the start transaction.
use super::{Api, Target};
use crate::catalog;
use queuecumber_core::management::*;
use serde_json::{Value, json};
use uuid::Uuid;

pub async fn registry() -> Outcome<Value> {
    let mut manifest = catalog::manifest().await?;
    require(manifest["handlers"].is_object(), INTERNAL)?;
    Ok(manifest["handlers"].take())
}

pub async fn start(
    api: &Api,
    target: &Target,
    r: &Operation<'_>,
    fingerprint: &[u8],
) -> Outcome<(u16, Value)> {
    let name = r.data["workflow"].as_str().ok_or(INVALID)?;
    let key = r.key.ok_or(INVALID)?;
    let binding = json!([r.scope, r.name, name]);
    let journal = &target.journal;
    if let Some(record) = journal.start_receipt(&binding, key, fingerprint).await? {
        return Ok((200, record));
    }
    let catalog = api.registry.get_or_try_init(registry).await?;
    let h = &catalog[name];
    require(
        h["kind"] == "workflow" && h["version"] == r.data["version"],
        failure(422, "UNREGISTERED"),
    )?;
    require(h["manual"] == true, failure(422, "MANUAL_START_DISABLED"))?;
    validate(&h["input"], &r.data["input"])?;
    let _slot = target
        .hooks
        .try_acquire()
        .map_err(|_| failure(429, "BUSY"))?;
    let run = Uuid::new_v4().to_string();
    let receipt = Uuid::new_v4().to_string();
    let fields = json!({
        "namespace":r.scope.namespace,"tenant":r.scope.tenant,"run":run,
        "workflow":name,"registration":h["registration"],"input":r.data["input"],"key":receipt
    });
    let args = json!({
        "dsn_env":target.dsn_env,"actor":r.user,"binding":binding,"key":key,
        "fields":fields,"reason":r.data["reason"],"fingerprint":fingerprint,
        "created":{"status":201,"response":{"outcome":"created","history_available":true}},
        "joined":{"status":200,"response":{"outcome":"joined","history_available":true}}
    });
    let module = journal
        .manual_module()
        .ok_or(failure(422, "MANUAL_START_DISABLED"))?;
    let result = catalog::invoke(module, "start", &args).await?;
    if let Some(err) = result["error"].as_str() {
        return Err(match err {
            "registration" => failure(422, "UNREGISTERED"),
            "disabled" => failure(422, "MANUAL_START_DISABLED"),
            "schema" => failure(422, "SCHEMA"),
            "constraint" => failure(409, "CONFLICT"),
            "unavailable" => OFFLINE,
            _ => INTERNAL,
        });
    }
    // A competing request won the advisory lock after our first lookup.
    if result["existing"] == true {
        return Ok((
            200,
            journal
                .start_receipt(&binding, key, fingerprint)
                .await?
                .ok_or(OFFLINE)?,
        ));
    }
    let id = result["run_id"].as_str().ok_or(INTERNAL)?;
    let choice = if id == run { "created" } else { "joined" };
    let mut value = args[choice]["response"].clone();
    value["run_id"] = json!(id);
    Ok((
        args[choice]["status"].as_u64().ok_or(INTERNAL)? as u16,
        value,
    ))
}
