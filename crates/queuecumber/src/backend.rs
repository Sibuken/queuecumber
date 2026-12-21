//! The binary links providers once. Source and destination are independent.
pub use queuecumber_core::backend::setting;
use queuecumber_core::backend::{Backend, select};
use std::{
    env,
    io::{Error, Result},
};

static PROVIDERS: &[&dyn Backend] = &[
    #[cfg(feature = "postgresql")]
    &queuecumber_postgres::PostgreSql {
        fault: crate::runtime::fault,
    },
];

fn resolve(key: &str) -> Result<&'static dyn Backend> {
    let name = match env::var(key) {
        Ok(value) => value,
        Err(env::VarError::NotPresent) => "postgresql".into(),
        Err(_) => return Err(Error::other(format!("invalid {key}"))),
    };
    select(PROVIDERS, &name).map_err(|_| Error::other(format!("unsupported {key}")))
}

pub fn configured() -> Result<&'static dyn Backend> {
    resolve("QUEUECUMBER_BACKEND")
}

pub fn source() -> Result<&'static dyn Backend> {
    resolve("QUEUECUMBER_OUTBOX_BACKEND")
}

pub async fn migrate(schema_only: bool) -> Result<()> {
    let backend = configured()?;
    let catalog = if schema_only {
        None
    } else {
        Some(
            crate::catalog::manifest()
                .await
                .map_err(|_| Error::other("could not load application catalog"))?,
        )
    };
    backend.migrate(catalog.as_ref()).await
}
