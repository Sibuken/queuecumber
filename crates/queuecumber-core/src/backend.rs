//! Storage factories. Only the executable chooses which providers to link.
use crate::{
    Demand, IntentSource, Journal, Notifications, StartTarget,
    management::{ClusterCache, JournalApi},
};
use async_trait::async_trait;
use serde_json::Value;
use std::{
    io::{Error, ErrorKind, Result},
    sync::Arc,
};

fn unsupported<T>(operation: &str) -> Result<T> {
    Err(Error::new(
        ErrorKind::Unsupported,
        format!("backend does not support {operation}"),
    ))
}

/// Override only capabilities that can be provided with their documented guarantees.
#[async_trait]
pub trait Backend: Send + Sync {
    fn name(&self) -> &'static str;
    fn worker(&self) -> Result<Arc<dyn Journal>> {
        unsupported("worker")
    }
    async fn migrate(&self, _catalog: Option<&Value>) -> Result<()> {
        unsupported("journal migration")
    }
    fn script(&self, _args: &[String]) -> Result<()> {
        unsupported("operator scripts")
    }
    fn observer(&self) -> Result<Box<dyn Demand>> {
        unsupported("observer")
    }
    async fn target(&self, _size: usize) -> Result<Box<dyn StartTarget>> {
        unsupported("relay target")
    }
    async fn outbox(&self, _size: usize) -> Result<Box<dyn IntentSource>> {
        unsupported("outbox source")
    }
    async fn install_outbox(&self) -> Result<()> {
        unsupported("outbox migration")
    }
    fn cache(&self, _dsn: String) -> Result<Arc<dyn ClusterCache>> {
        unsupported("cache")
    }
    fn views(&self, _dsn: String) -> Result<Arc<dyn JournalApi>> {
        unsupported("management API")
    }
    fn webhooks(&self, _dsn: String) -> Result<Arc<dyn Notifications>> {
        unsupported("webhooks")
    }
}

/// No implicit fallback on a typo or an ambiguous registration.
pub fn select<'a>(providers: &[&'a dyn Backend], name: &str) -> Result<&'a dyn Backend> {
    let mut found = providers
        .iter()
        .copied()
        .filter(|p| p.name() == name && !name.is_empty());
    match (found.next(), found.next()) {
        (Some(provider), None) => Ok(provider),
        (Some(_), Some(_)) => Err(Error::other("duplicate backend registration")),
        _ => Err(Error::other("unsupported backend")),
    }
}

pub fn setting(key: &str) -> Result<String> {
    std::env::var(key)
        .ok()
        .filter(|s| !s.trim().is_empty())
        .ok_or_else(|| Error::other(format!("Set {key}")))
}
