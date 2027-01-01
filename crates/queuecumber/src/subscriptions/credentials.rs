//! Only a trusted worker resolves references and opens sealed credentials.
use super::{
    Error, Result, Value, json,
    policy::{Binding, Policy, Versions},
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

// A provider runs only at connection time, never on a delivery. Serialize
// imports so simultaneous reconnects cannot start a fleet of Python processes.
static PROVIDER: tokio::sync::Semaphore = tokio::sync::Semaphore::const_new(1);
const MAX_REPLY: u64 = 8192;

fn temporary() -> Error {
    Error::new("ProviderUnavailable", "credentials")
}

async fn invoke(request: Value) -> Result<Value> {
    use std::{process::Stdio, time::Duration};
    use tokio::{
        io::{AsyncReadExt, AsyncWriteExt},
        process::Command,
    };

    let _slot = PROVIDER.acquire().await.map_err(|_| invalid())?;
    tokio::time::timeout(Duration::from_secs(5), async {
        let mut command = Command::new("python");
        command.args(["-P", "-m", "queuecumber._runtime.secret_provider"]);
        for key in [
            "QUEUECUMBER_API_KEY",
            "QUEUECUMBER_API_KEYS",
            "QUEUECUMBER_SESSION_SECRET",
            "QUEUECUMBER_DSN",
            "QUEUECUMBER_LISTEN_DSN",
            "QUEUECUMBER_SUBSCRIPTION_POLICY",
        ] {
            command.env_remove(key);
        }
        let mut child = command
            .stdin(Stdio::piped())
            .stdout(Stdio::piped())
            .stderr(Stdio::null())
            .kill_on_drop(true)
            .spawn()
            .map_err(|_| invalid())?;
        let mut input = child.stdin.take().ok_or_else(invalid)?;
        input
            .write_all(request.to_string().as_bytes())
            .await
            .map_err(|_| invalid())?;
        drop(input);
        let mut data = Vec::new();
        child
            .stdout
            .take()
            .ok_or_else(invalid)?
            .take(MAX_REPLY + 1)
            .read_to_end(&mut data)
            .await
            .map_err(|_| invalid())?;
        if data.len() as u64 > MAX_REPLY || !child.wait().await.map_err(|_| invalid())?.success() {
            return Err(invalid());
        }
        let reply = json::parse(&data, 2, "credentials").map_err(|_| invalid())?;
        if reply["retry"] == true {
            return Err(temporary());
        }
        Ok(reply)
    })
    .await
    .map_err(|_| temporary())?
}

pub(super) async fn check_providers(policy: &Policy) -> Result<()> {
    let names = policy.providers();
    if !names.is_empty()
        && (std::env::var_os("QUEUECUMBER_APP").is_none()
            || invoke(json!({"check":names})).await?["ready"] != true)
    {
        return Err(invalid());
    }
    Ok(())
}

/// Resolve only local paths or providers selected by the verified policy.
/// Resolve every connection, including reconnects after a reader restart.
pub(super) async fn resolve(policy: &Policy, rule: &Binding, row: &Value) -> Result<Secret> {
    let cfg = &row["config"];
    let credential = &cfg["credential"];
    let version = credential["version"].as_str().ok_or_else(invalid)?;
    let value = match credential["kind"].as_str() {
        Some("ref") => {
            if let Versions::Files(files) = &rule.versions {
                let path = files.get(version).ok_or_else(invalid)?;
                let bytes = tokio::fs::read(path).await.map_err(|_| invalid())?;
                json::parse(&bytes, 8, "credentials").map_err(|_| invalid())?
            } else {
                let token = &row["token"];
                let endpoint = &cfg["endpoint"];
                invoke(json!({
                    "provider":rule.provider, "id":credential["id"], "version":version,
                    "namespace":token["namespace"], "tenant":token["tenant"],
                    "subscription":row["name"], "source_id":token["id"],
                    "host":endpoint["host"], "port":endpoint["port"],
                    "virtual_host":endpoint["virtual_host"], "tls_profile":endpoint["tls_profile"],
                }))
                .await?
            }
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
