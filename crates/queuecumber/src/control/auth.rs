//! API keys are loaded once. Only the gateway handles credentials.
use super::{Api, Cluster};
use base64::{Engine, engine::general_purpose::URL_SAFE_NO_PAD as B64};
use queuecumber_core::management::*;
use ring::hmac;
use serde::Deserialize;
use serde_json::{Value, json};
use sha2::{Digest, Sha256};
use std::{
    collections::{BTreeSet, HashMap},
    env,
    io::{self, Error},
};
use subtle::ConstantTimeEq;
use time::{OffsetDateTime, format_description::well_known::Rfc3339};

pub enum Session {
    Response(Value),
    Subject(String),
}

const COOKIE: &str = "__Host-qc_session";
const TTL: i64 = 1800;
const CURSOR: Failure = failure(400, "CURSOR");

#[derive(Deserialize, PartialEq)]
#[serde(rename_all = "lowercase")]
enum Role {
    Read,
    Operator,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Config {
    name: String,
    key: String,
    role: Role,
    scopes: Vec<Scope>,
    #[serde(default)]
    workflows: Vec<String>,
}

struct Access {
    digest: [u8; 32],
    signing: hmac::Key,
    scopes: Vec<Scope>,
    grant: Grant,
}

pub struct Trust {
    origin: String,
    keys: HashMap<String, Access>,
}

fn valid_key(key: &str) -> bool {
    (32..=512).contains(&key.len()) && key.bytes().all(|c| c.is_ascii_graphic())
}

fn now() -> i64 {
    OffsetDateTime::now_utc().unix_timestamp()
}

impl Trust {
    pub fn load(clusters: &HashMap<String, Cluster>, port: u16) -> io::Result<Self> {
        let origin =
            env::var("QUEUECUMBER_ORIGIN").unwrap_or_else(|_| format!("http://127.0.0.1:{port}"));
        let secret = match env::var("QUEUECUMBER_SESSION_SECRET") {
            Ok(s) if valid_key(&s) => s,
            Err(env::VarError::NotPresent) => B64.encode(rand::random::<[u8; 32]>()),
            _ => return Err(Error::other("invalid QUEUECUMBER_SESSION_SECRET")),
        };
        Self::parse(
            origin,
            &crate::backend::setting("QUEUECUMBER_API_KEYS")?,
            &secret,
            clusters,
        )
    }

    fn parse(
        origin: String,
        raw: &str,
        secret: &str,
        clusters: &HashMap<String, Cluster>,
    ) -> io::Result<Self> {
        if !url::Url::parse(&origin).is_ok_and(|url| {
            url.origin().ascii_serialization() == origin
                && (url.scheme() == "https"
                    || (url.scheme() == "http"
                        && matches!(url.host_str(), Some("localhost" | "127.0.0.1"))))
        }) {
            return Err(Error::other("invalid QUEUECUMBER_ORIGIN"));
        }
        let invalid = || Error::other("invalid QUEUECUMBER_API_KEYS");
        let records: Vec<Config> = serde_json::from_str(raw).map_err(|_| invalid())?;
        let root = hmac::Key::new(hmac::HMAC_SHA256, secret.as_bytes());
        let mut keys = HashMap::new();
        let mut digests = BTreeSet::new();
        for mut record in records {
            record.scopes.sort();
            let digest: [u8; 32] = Sha256::digest(record.key.as_bytes()).into();
            if !valid_key(&record.key)
                || !digests.insert(digest)
                || keys.contains_key(&record.name)
                || record.name.trim().is_empty()
                || record.name.len() > 128
                || record.name.chars().any(char::is_control)
                || record.scopes.is_empty()
                || record.scopes.windows(2).any(|s| s[0] == s[1])
                || record
                    .scopes
                    .iter()
                    .any(|s| !clusters.contains_key(&s.cluster) || s.namespace.trim().is_empty())
            {
                return Err(invalid());
            }
            let rights = match record.role {
                Role::Read => ["clusters.read", "runs.read", "catalog.read"]
                    .into_iter()
                    .map(String::from)
                    .collect(),
                Role::Operator => clusters
                    .values()
                    .flat_map(|c| c.permissions.iter().cloned())
                    .collect(),
            };
            let signing = hmac::Key::new(hmac::HMAC_SHA256, hmac::sign(&root, &digest).as_ref());
            keys.insert(
                record.name,
                Access {
                    digest,
                    signing,
                    scopes: record.scopes,
                    grant: Grant {
                        rights,
                        workflows: record.workflows,
                    },
                },
            );
        }
        if keys.is_empty() {
            return Err(invalid());
        }
        Ok(Self { origin, keys })
    }

    fn identify(&self, token: &str) -> Outcome<&str> {
        let digest = Sha256::digest(token.as_bytes());
        self.keys
            .iter()
            .find(|(_, v)| bool::from(v.digest.ct_eq(&digest)))
            .map(|(name, _)| name.as_str())
            .ok_or(UNAUTHENTICATED)
    }

    // Keep the API key, its digest, and the query filters out of the signed payload.
    fn seal(&self, user: &str, context: &Value, expires: i64, data: Value) -> Outcome<String> {
        let key = &self.keys.get(user).ok_or(UNAUTHENTICATED)?.signing;
        let payload = B64.encode(json!([user, expires, data]).to_string());
        let tag = hmac::sign(key, format!("{context}.{payload}").as_bytes());
        Ok(format!("{payload}.{}", B64.encode(tag)))
    }

    fn open(&self, value: &str, context: &Value) -> Outcome<(String, i64, Value)> {
        let (payload, signature) = value.split_once('.').ok_or(UNAUTHENTICATED)?;
        let bytes = B64.decode(payload).map_err(|_| UNAUTHENTICATED)?;
        let (user, expires, data): (String, i64, Value) =
            serde_json::from_slice(&bytes).map_err(|_| UNAUTHENTICATED)?;
        let key = &self.keys.get(&user).ok_or(UNAUTHENTICATED)?.signing;
        hmac::verify(
            key,
            format!("{context}.{payload}").as_bytes(),
            &B64.decode(signature).map_err(|_| UNAUTHENTICATED)?,
        )
        .map_err(|_| UNAUTHENTICATED)?;
        require(expires > now(), UNAUTHENTICATED)?;
        Ok((user, expires, data))
    }

    pub fn cursor(&self, user: &str, context: &Value, pos: Value) -> Outcome<String> {
        self.seal(user, context, now() + 600, pos)
    }
    pub fn position(&self, user: &str, context: &Value, token: &str) -> Outcome<Value> {
        let (owner, _, pos) = self.open(token, context).map_err(|_| CURSOR)?;
        require(user == owner, CURSOR)?;
        Ok(pos)
    }
    pub fn grant(&self, user: &str, scope: &Scope, ceiling: &BTreeSet<String>) -> Outcome<Grant> {
        let access = self.keys.get(user).ok_or(UNAUTHENTICATED)?;
        require(access.scopes.contains(scope), MISSING)?;
        Ok(Grant {
            rights: access.grant.rights.intersection(ceiling).cloned().collect(),
            workflows: access.grant.workflows.clone(),
        })
    }
}

fn cookie(value: &str) -> Outcome<Option<&str>> {
    let mut tokens = value
        .split(';')
        .filter_map(|s| s.trim().split_once('='))
        .filter(|(k, _)| *k == COOKIE);
    let first = tokens.next().map(|(_, v)| v);
    require(tokens.next().is_none(), UNAUTHENTICATED)?;
    Ok(first)
}

fn details(user: &str, expiry: i64, csrf: &Value) -> Outcome<Value> {
    let expires = OffsetDateTime::from_unix_timestamp(expiry)
        .map_err(|_| INTERNAL)?
        .format(&Rfc3339)
        .map_err(|_| INTERNAL)?;
    Ok(json!({"subject":user,"expires_at":expires,"csrf":csrf}))
}

impl Api {
    pub async fn session(&self, req: &Value, route: &super::contract::Route) -> Outcome<Session> {
        let headers = &req["headers"];
        require(
            !headers.as_object().ok_or(DENIED)?.keys().any(|k| {
                ["x-forwarded", "x-auth-", "x-remote-"]
                    .iter()
                    .any(|prefix| k.starts_with(prefix))
                    || matches!(k.as_str(), "forwarded" | "x-qc-subject" | "x-qc-proxy")
            }),
            failure(403, "UNTRUSTED_IDENTITY"),
        )?;
        let op = route.operation.as_str();
        let current = cookie(headers["cookie"].as_str().unwrap_or_default())?;
        let write = req["method"] != "GET";
        let trust = &self.trust;
        let (user, mut row) = if let Some(value) = headers["authorization"].as_str() {
            require(current.is_none() && op != "login", DENIED)?;
            let (scheme, key) = value.split_once(' ').ok_or(UNAUTHENTICATED)?;
            require(scheme.eq_ignore_ascii_case("bearer"), UNAUTHENTICATED)?;
            let name = trust.identify(key)?;
            (name.to_owned(), json!({"subject":name}))
        } else {
            if write {
                require(headers["origin"] == trust.origin, failure(403, "ORIGIN"))?;
            }
            let epoch = crate::panel::session_epoch().await.map_err(|_| OFFLINE)?;
            let context = json!(["session", epoch]);
            if op == "login" {
                let data = route.decode(req)?;
                let user = trust.identify(data["token"].as_str().ok_or(INVALID)?)?;
                let csrf = json!(B64.encode(rand::random::<[u8; 32]>()));
                let expires = now() + TTL;
                let session = details(user, expires, &csrf)?;
                let secret = trust.seal(user, &context, expires, csrf)?;
                return Ok(Session::Response(
                    json!({"status":200,"body":session,"cookie":format!("{COOKIE}={secret}; Path=/; Max-Age={TTL}; Secure; HttpOnly; SameSite=Lax")}),
                ));
            }
            let (user, expiry, csrf) = trust.open(current.ok_or(UNAUTHENTICATED)?, &context)?;
            if write {
                require(headers["x-csrf-token"] == csrf, failure(403, "CSRF"))?;
            }
            let row = if op == "sessionStatus" {
                details(&user, expiry, &csrf)?
            } else {
                Value::Null
            };
            (user, row)
        };
        match op {
            "logout" => Ok(Session::Response(
                json!({"status":200,"body":{"signed_out":true},"cookie":format!("{COOKIE}=; Path=/; Max-Age=0; Secure; HttpOnly; SameSite=Lax")}),
            )),
            "sessionStatus" => {
                row["scopes"] = json!(self.scopes(&user)?);
                Ok(Session::Response(json!({"status":200,"body":row})))
            }
            _ => Ok(Session::Subject(user)),
        }
    }

    pub fn scopes(&self, user: &str) -> Outcome<Vec<Value>> {
        let mut items = Vec::new();
        for scope in &self.trust.keys.get(user).ok_or(UNAUTHENTICATED)?.scopes {
            let grant = self
                .trust
                .grant(user, scope, &self.targets[&scope.cluster].permissions)?;
            let mut item = json!(scope);
            item["permissions"] = json!(grant.rights);
            items.push(item)
        }
        Ok(items)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    fn config(key: &str) -> Value {
        json!({"key":key,"name":"operator","role":"operator","scopes":[{"cluster":"east","namespace":"cloud","tenant":"a"}]})
    }
    fn parse(config: Value) -> io::Result<Trust> {
        let clusters = HashMap::from([(
            "east".to_owned(),
            Cluster {
                dsn_env: "DB".into(),
                permissions: BTreeSet::from(["runs.read".to_owned()]),
            },
        )]);
        Trust::parse(
            "https://example.test".into(),
            &config.to_string(),
            &"s".repeat(32),
            &clusters,
        )
    }
    #[test]
    fn rejects_invalid_configuration() {
        let a = config(&"a".repeat(32));
        for record in [
            json!([]),
            json!([config("short")]),
            json!([a, a]),
            json!([a, config(&"b".repeat(32))]),
        ] {
            assert!(parse(record).is_err());
        }
        let mut b = a.clone();
        b["name"] = json!("other");
        assert!(parse(json!([a, b])).is_err());
        for (field, val) in [
            ("scopes", json!([])),
            ("role", json!("admin")),
            ("unknown", json!(true)),
        ] {
            let mut b = a.clone();
            b[field] = val;
            assert!(parse(json!([b])).is_err());
        }
        assert!(cookie("__Host-qc_session=a; __Host-qc_session=b").is_err());
    }
    #[test]
    fn verifies_context_expiry_and_rotation() {
        let a = config(&"a".repeat(32));
        let issuer = parse(json!([a])).unwrap();
        let other = parse(json!([a])).unwrap();
        let rotated = parse(json!([config(&"b".repeat(32))])).unwrap();
        let ctx = json!(["session", ""]);
        let token = issuer
            .seal("operator", &ctx, now() + 60, json!("csrf"))
            .unwrap();
        assert_eq!(other.open(&token, &ctx).unwrap().2, "csrf");
        assert!(rotated.open(&token, &ctx).is_err());
        assert!(other.open(&token, &json!(["page"])).is_err());
        let expired = issuer.seal("operator", &ctx, now(), json!("csrf")).unwrap();
        assert!(other.open(&expired, &ctx).is_err());
        let page = issuer
            .cursor("operator", &json!(["page"]), json!(30))
            .unwrap();
        assert!(other.open(&page, &ctx).is_err());
        assert!(
            other
                .position("operator", &json!(["page", "a"]), &page)
                .is_err()
        );
    }
}
