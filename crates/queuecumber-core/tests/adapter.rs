//! A third-party receiver uses only the public core API and no database driver.
use async_trait::async_trait;
use queuecumber_core::{Delivery, StartTarget, backend::Backend};
use serde_json::Value;
use std::{collections::HashMap, io::Result, sync::Mutex};

pub struct Inbox;
#[async_trait]
impl Backend for Inbox {
    fn name(&self) -> &'static str {
        "inbox"
    }
    async fn target(&self, _size: usize) -> Result<Box<dyn StartTarget>> {
        Ok(Box::new(Receiver::default()))
    }
}

type Key = (String, String, String, String);
#[derive(Default)]
struct Receiver(Mutex<HashMap<Key, Value>>);
#[async_trait]
impl StartTarget for Receiver {
    async fn submit(&self, request: &Value) -> Delivery {
        let [Some(ns), Some(tenant), Some(workflow), Some(key), Some(id)] =
            ["namespace", "tenant", "workflow", "key", "run"].map(|k| request[k].as_str())
        else {
            return Delivery::Review("invalid".into());
        };
        let mut rows = self.0.lock().unwrap();
        let saved = rows
            .entry((ns.into(), tenant.into(), workflow.into(), key.into()))
            .or_insert_with(|| request.clone());
        let mut retry = request.clone();
        retry["run"] = saved["run"].clone();
        if *saved == retry {
            Delivery::Accepted(saved["run"].as_str().unwrap_or(id).into())
        } else {
            Delivery::Review("conflict".into())
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use queuecumber_core::backend::select;
    use serde_json::json;
    use std::io::ErrorKind;
    #[tokio::test]
    async fn adapter_selection_and_repeated_delivery() {
        let registry: &[&dyn Backend] = &[&Inbox];
        assert!(select(registry, "unknown").is_err());
        assert!(select(&[&Inbox, &Inbox], "inbox").is_err());
        let backend = select(registry, "inbox").unwrap();
        assert!(matches!(backend.worker(),Err(e) if e.kind()==ErrorKind::Unsupported));
        assert!(matches!(backend.outbox(1).await,Err(e) if e.kind()==ErrorKind::Unsupported));
        let target = backend.target(1).await.unwrap();
        let mut order = json!({"namespace":"orders","workflow":"orders.ship.v1","tenant":"shop","key":"order-17","run":"one","input":"BOX-17"});
        assert_eq!(
            target.submit(&order).await,
            Delivery::Accepted("one".into())
        );
        order["run"] = json!("two");
        assert_eq!(
            target.submit(&order).await,
            Delivery::Accepted("one".into())
        );
        order["input"] = json!("BOX-18");
        assert!(matches!(target.submit(&order).await, Delivery::Review(_)));
        order["tenant"] = json!("other");
        assert_eq!(
            target.submit(&order).await,
            Delivery::Accepted("two".into())
        );
    }
}
