//! PostgreSQL configuration belongs to this provider, including pool sizing.
use crate::{Postgres, control, migrate, outbox, watch};
use async_trait::async_trait;
use queuecumber_core::{
    Demand, IntentSource, Journal, Notifications, StartTarget,
    backend::{Backend, setting},
    management::{ClusterCache, JournalApi},
};
use serde_json::Value;
use std::{
    env,
    io::{Error, Result},
    sync::Arc,
};

pub struct PostgreSql {
    pub fault: fn(&str) -> bool,
}

#[async_trait]
impl Backend for PostgreSql {
    fn name(&self) -> &'static str {
        "postgresql"
    }
    async fn migrate(&self, catalog: Option<&Value>) -> Result<()> {
        migrate::journal(setting("QUEUECUMBER_LISTEN_DSN")?, catalog).await
    }
    fn script(&self, args: &[String]) -> Result<()> {
        crate::script(args)
    }
    fn worker(&self) -> Result<Arc<dyn Journal>> {
        let size = env::var("QUEUECUMBER_DB_POOL_SIZE").map_or(Ok(8), |s| {
            s.parse()
                .map_err(|_| Error::other("QUEUECUMBER_DB_POOL_SIZE"))
        })?;
        Ok(Arc::new(Postgres::new(
            setting("QUEUECUMBER_DSN")?,
            setting("QUEUECUMBER_LISTEN_DSN")?,
            size,
            self.fault,
        )?))
    }
    async fn target(&self, size: usize) -> Result<Box<dyn StartTarget>> {
        Ok(Box::new(
            outbox::Target::open(setting("QUEUECUMBER_DSN")?, size).await?,
        ))
    }
    fn observer(&self) -> Result<Box<dyn Demand>> {
        Ok(Box::new(watch::Watcher::new(setting("WATCH_DSN")?)))
    }
    fn cache(&self, dsn: String) -> Result<Arc<dyn ClusterCache>> {
        Ok(Arc::new(control::Views::new(dsn)))
    }
    fn views(&self, dsn: String) -> Result<Arc<dyn JournalApi>> {
        Ok(Arc::new(control::Views::new(dsn)))
    }
    fn webhooks(&self, dsn: String) -> Result<Arc<dyn Notifications>> {
        Ok(Arc::new(control::Webhooks::new(dsn)))
    }
    async fn outbox(&self, size: usize) -> Result<Box<dyn IntentSource>> {
        Ok(Box::new(
            outbox::Outbox::open(setting("QUEUECUMBER_OUTBOX_DSN")?, size).await?,
        ))
    }
    async fn install_outbox(&self) -> Result<()> {
        migrate::outbox(setting("QUEUECUMBER_OUTBOX_DSN")?).await
    }
}
