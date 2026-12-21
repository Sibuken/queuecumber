//! Only the manifest pinned by the operator's read-only release pointer is routable.
use axum::{
    http::{StatusCode, header},
    response::{IntoResponse, Response},
};
use serde::Deserialize;
use sha2::{Digest, Sha256};
use std::{collections::HashMap, fmt::Write, fs, path::PathBuf};

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct Manifest {
    api_min: u32,
    api_max: u32,
    files: HashMap<String, String>,
}

fn sha256_hex(data: &[u8]) -> String {
    let mut hex = String::with_capacity(64);
    for byte in Sha256::digest(data) {
        write!(hex, "{byte:02x}").expect("writing to a String cannot fail");
    }
    hex
}

fn asset(root: PathBuf, path: &str) -> Option<Response> {
    let id = fs::read_to_string(root.join("current")).ok()?;
    if id.len() != 64 || !id.bytes().all(|c| c.is_ascii_hexdigit()) {
        return None;
    }
    let dir = root.join(&id);
    let bytes = fs::read(dir.join("bundle.json")).ok()?;
    if sha256_hex(&bytes) != id {
        return None;
    }
    let bundle: Manifest = serde_json::from_slice(&bytes).ok()?;
    if bundle.api_min > 1 || bundle.api_max < 1 {
        return None;
    }
    if path == "/ui-version" {
        return Some(id.into_response());
    }
    let file = match path {
        "/" | "/index.html" => "index.html",
        s if s.starts_with("/assets/") && !s[8..].contains('/') => &s[1..],
        _ => return None,
    };
    let hash = bundle.files.get(file)?;
    let data = fs::read(dir.join(file)).ok()?;
    if &sha256_hex(&data) != hash {
        return None;
    }
    if file == "index.html" {
        let nonce = format!("{:032x}", rand::random::<u128>());
        let html = String::from_utf8(data)
            .ok()?
            .replace("__QC_NONCE__", &nonce)
            .replace("__QC_RELEASE__", &id);
        let csp = format!(
            "default-src 'none'; script-src 'self'; style-src 'self' 'nonce-{nonce}'; style-src-attr 'none'; img-src 'self'; connect-src 'self'; base-uri 'none'; object-src 'none'; frame-ancestors 'none'; form-action 'self'"
        );
        Some(
            (
                [
                    (header::CONTENT_TYPE, "text/html; charset=utf-8"),
                    (header::CONTENT_SECURITY_POLICY, &csp),
                ],
                html,
            )
                .into_response(),
        )
    } else {
        let mime = match file.rsplit('.').next()? {
            "css" => "text/css",
            "js" => "text/javascript",
            _ => return None,
        };
        Some(([(header::CONTENT_TYPE, mime)], data).into_response())
    }
}
pub async fn serve(path: String) -> Response {
    let Some(root) = std::env::var_os("QUEUECUMBER_UI_DIR") else {
        return StatusCode::NOT_FOUND.into_response();
    };
    let mut res = tokio::task::spawn_blocking(move || asset(root.into(), &path))
        .await
        .ok()
        .flatten()
        .unwrap_or_else(|| StatusCode::NOT_FOUND.into_response());
    res.headers_mut()
        .insert(header::X_CONTENT_TYPE_OPTIONS, "nosniff".parse().unwrap());
    res
}

/// Critical bundle installs invalidate cookies across replicas sharing this directory.
pub async fn session_epoch() -> std::io::Result<String> {
    let Some(root) = std::env::var_os("QUEUECUMBER_UI_DIR") else {
        return Ok(String::new());
    };
    match tokio::fs::read_to_string(PathBuf::from(root).join("session-epoch")).await {
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => Ok(String::new()),
        result => result,
    }
}
