//! Only the trusted worker holds an identity. SQL and management see ciphertext.
use super::{
    Error, Result, Value, json,
    policy::{Binding, Policy},
};
use age::{
    pq::{Identity, Recipient},
    secrecy::ExposeSecret,
};
use base64::{Engine, engine::general_purpose::STANDARD};
use queuecumber_core::sources::Secret;
use std::{fs, io::Write};

fn invalid() -> Error {
    Error::new("CredentialUnavailable", "credentials")
}

pub fn generate(path: &str) -> Result<Value> {
    let id = Identity::generate();
    let mut options = fs::OpenOptions::new();
    options.create_new(true).write(true);
    #[cfg(unix)]
    {
        use std::os::unix::fs::OpenOptionsExt;
        options.mode(0o600);
    }
    options
        .open(path)
        .and_then(|mut file| file.write_all(id.to_string().expose_secret().as_bytes()))
        .map_err(|_| invalid())?;
    Ok(json!({"recipient":id.to_public().to_string()}))
}

fn recipient() -> Result<Recipient> {
    std::env::var("QUEUECUMBER_SUBSCRIPTION_RECIPIENT")
        .map_err(|_| invalid())?
        .parse()
        .map_err(|_| invalid())
}

pub fn seal(value: &Value) -> Result<Value> {
    encrypt(&recipient()?, value)
}

fn encrypt(key: &Recipient, value: &Value) -> Result<Value> {
    let sealed = age::encrypt(key, value.to_string().as_bytes()).map_err(|_| invalid())?;
    Ok(json!({"key_id":key.to_string(),"sealed":STANDARD.encode(sealed)}))
}

fn identity(path: &str) -> Result<Identity> {
    fs::read_to_string(path)
        .map_err(|_| invalid())?
        .trim()
        .parse()
        .map_err(|_| invalid())
}

fn open(key: &Identity, envelope: &Value, binding: &Value) -> Result<Value> {
    if envelope["key_id"] != key.to_public().to_string() {
        return Err(invalid());
    }
    let bytes = STANDARD
        .decode(envelope["sealed"].as_str().ok_or_else(invalid)?)
        .map_err(|_| invalid())?;
    let plain = age::decrypt(key, &bytes).map_err(|_| invalid())?;
    let value = json::parse(&plain, 8, "credentials").map_err(|_| invalid())?;
    if binding.is_null() || value["binding"] != *binding {
        return Err(invalid());
    }
    Ok(value)
}

/// Resolve only local paths selected by the verified policy. Read on every
/// connection so a restart can pick up a newly mounted file.
pub(super) async fn resolve(policy: &Policy, rule: &Binding, row: &Value) -> Result<Secret> {
    let cfg = &row["config"];
    let credential = &cfg["credential"];
    let version = credential["version"].as_str().ok_or_else(invalid)?;
    let value = match credential["kind"].as_str() {
        Some("ref") => {
            let path = rule.versions.get(version).ok_or_else(invalid)?;
            let bytes = tokio::fs::read(path).await.map_err(|_| invalid())?;
            json::parse(&bytes, 8, "credentials").map_err(|_| invalid())?
        }
        Some("inline") => {
            let token = &row["token"];
            let binding = json!({
                "namespace": token["namespace"], "tenant": token["tenant"],
                "id": token["id"], "endpoint": cfg["endpoint"], "version": version,
            });
            let envelope = row["envelope"].clone();
            let id = envelope["key_id"].as_str().ok_or_else(invalid)?;
            let path = policy.identities.get(id).ok_or_else(invalid)?.clone();
            tokio::task::spawn_blocking(move || open(&identity(&path)?, &envelope, &binding))
                .await
                .map_err(|_| invalid())??
        }
        _ => return Err(invalid()),
    };
    Ok(Secret {
        username: value["username"].as_str().ok_or_else(invalid)?.into(),
        password: value["password"].as_str().ok_or_else(invalid)?.into(),
    })
}

#[cfg(feature = "postgresql")]
pub(crate) async fn rotate(file: &str) -> std::io::Result<()> {
    let failed = || std::io::Error::other("invalid identity, recipient, or protected binding");
    let key = identity(file).map_err(|_| failed())?;
    let target = recipient().map_err(|_| failed())?;
    let old_id = key.to_public().to_string();
    let count = queuecumber_postgres::migrate::rotate_subscription_keys(
        crate::backend::setting("QUEUECUMBER_LISTEN_DSN")?,
        &old_id,
        |package, binding| {
            let value = open(&key, package, binding).map_err(|_| failed())?;
            encrypt(&target, &value).map_err(|_| failed())
        },
    )
    .await?;
    println!("{}", json!({"rotated":count}));
    Ok(())
}
