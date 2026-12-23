//! Apply the configured permission ceiling before opening a scoped journal.
use super::{Api, application, auth, contract};
use queuecumber_core::{Projection, View, management::*};
use serde_json::{Value, json};
use sha2::{Digest, Sha256};
use std::collections::BTreeSet;

impl Api {
    async fn clusters(&self, user: &str) -> Outcome<Value> {
        let mut items = Vec::new();
        let mut seen = BTreeSet::new();
        for row in self.scopes(user)? {
            let id = row["cluster"].as_str().ok_or(INTERNAL)?;
            if !row["permissions"]
                .as_array()
                .is_some_and(|p| p.iter().any(|v| v == "clusters.read"))
                || !seen.insert(id.to_owned())
            {
                continue;
            }
            let online = self.targets[id].journal.ping().await.is_ok();
            let mut item = json!({"cluster_id":id,"available":online});
            if let Some(last) = self.cache.last_sync(id, online).await.unwrap_or_default() {
                item["last_sync"] = last;
            }
            items.push(item)
        }
        require(!items.is_empty(), DENIED)?;
        Ok(json!({"status":200,"body":{"items":items}}))
    }

    pub(super) async fn process(&self, req: &Value) -> Outcome<Value> {
        let (route, path, query) = contract::parse(&self.routes, req)?;
        let name = route.operation.as_str();
        let user = match self.session(req, route).await? {
            auth::Session::Response(reply) => return Ok(reply),
            auth::Session::Subject(subject) => subject,
        };
        if name == "listClusters" {
            return self.clusters(&user).await;
        }
        let namespace = query["namespace"].as_str().ok_or(INVALID)?;
        let tenant = query["tenant_id"].as_str().unwrap_or_default();
        let ids: Vec<_> = if name == "watchClusters" {
            query["clusters"]
                .as_str()
                .ok_or(INVALID)?
                .split(',')
                .collect()
        } else {
            vec![path["cluster_id"].as_str().ok_or(MISSING)?]
        };
        require(
            ids.iter().collect::<BTreeSet<_>>().len() == ids.len(),
            failure(400, "INVALID_REQUEST"),
        )?;
        let mut stream = Vec::new();
        for cluster in ids {
            let target = self.targets.get(cluster).ok_or(MISSING)?;
            let scope = Scope {
                cluster: cluster.into(),
                namespace: namespace.into(),
                tenant: tenant.into(),
            };
            let mut grant = self.trust.grant(&user, &scope, &target.permissions)?;
            if name == "getCapacity" {
                require(grant.rights.contains("queues.read"), DENIED)?;
            }
            if name == "getAttention" {
                let infra = Scope {
                    tenant: String::new(),
                    ..scope.clone()
                };
                if namespace != "cloud"
                    || self
                        .trust
                        .grant(&user, &infra, &target.permissions)
                        .is_err()
                {
                    grant.rights.remove("workers.read");
                    grant.rights.remove("queues.read");
                }
            }
            require(
                grant.rights.contains(&route.permission)
                    && ((path.get("run_id").is_none() && name != "listReviews")
                        || grant.rights.contains("runs.read")),
                DENIED,
            )?;
            let data = route.decode(req)?;
            require(!tenant.is_empty() || namespace == "cloud", MISSING)?;
            if let Ok(operation) = serde_json::from_value::<View>(json!(name)) {
                require(req["method"] == "GET", DENIED)?;
                let plan = Projection {
                    operation,
                    cluster: cluster.into(),
                    namespace: namespace.into(),
                    tenant: tenant.into(),
                    path,
                };
                let value = target
                    .journal
                    .read(&plan)
                    .await
                    .map_err(|_| OFFLINE)?
                    .ok_or(MISSING)?;
                return Ok(json!({"status":200,"body":value}));
            }
            if matches!(name, "startWorkflow" | "applySchedule") {
                require(
                    grant.workflows.iter().any(|w| data["workflow"] == *w),
                    failure(422, "UNREGISTERED"),
                )?;
            }
            let registry = if matches!(name, "listWorkflows" | "applySchedule" | "sendSignal")
                || (name == "resolveReview" && data["decision"] == "confirm_success")
            {
                self.registry.get_or_try_init(application::registry).await?
            } else {
                &Value::Null
            };
            let key = req["headers"]["idempotency-key"].as_str();
            let mut query = query.clone();
            let cursor = query.as_object_mut().ok_or(INTERNAL)?.remove("cursor");
            let context = json!(["page", scope, name, path, query]);
            if let Some(token) = cursor.as_ref().and_then(Value::as_str) {
                query["cursor"] = self.trust.position(&user, &context, token)?;
            }
            let r = Operation {
                name,
                user: &user,
                scope: &scope,
                grant: &grant,
                path: &path,
                query: &query,
                data: &data,
                key,
                registry,
            };
            if req["method"] != "GET" {
                require(key.is_some_and(|s| !s.trim().is_empty()), INVALID)?;
                let digest = Sha256::digest(legacy_json(r.data).as_bytes());
                let (status, result) = if name == "startWorkflow" {
                    application::start(self, target, &r, &digest).await?
                } else {
                    target.journal.command(&r, &digest).await?
                };
                return Ok(json!({"status":status,"body":result}));
            }
            let page = target.journal.read_page(&r).await;
            if !name.starts_with("watch") {
                let mut value = page?;
                if let Some(position) = value.get_mut("next_cursor") {
                    *position = json!(self.trust.cursor(&user, &context, position.take())?);
                }
                match name {
                    "getInput" | "getResult" => redact(&mut value["value"]),
                    "getGraph" => links(&mut value, &grant.rights, &self.links),
                    _ => (),
                }
                return Ok(json!({"status":200,"body":value}));
            }
            let mut snapshot = if name == "watchClusters" {
                match page {
                    Ok(page) => {
                        let _ = self.cache.save_page(&user, &scope, &page).await;
                        json!({"available":true,"last_sync":page["as_of"],"items":page["items"]})
                    }
                    Err(OFFLINE) => {
                        let mut cached = self
                            .cache
                            .cached_page(&user, &scope)
                            .await
                            .unwrap_or_default()
                            .unwrap_or_else(|| json!({"items":[]}));
                        cached["available"] = json!(false);
                        cached
                    }
                    Err(error) => return Err(error),
                }
            } else {
                json!({"items":page?["items"]})
            };
            snapshot["cluster_id"] = json!(cluster);
            snapshot["namespace"] = json!(namespace);
            snapshot["tenant_id"] = json!(tenant);
            stream.push(snapshot);
        }
        Ok(json!({"stream":stream}))
    }
}

// Existing receipts use Python json.dumps(sort_keys=True, ensure_ascii=True).
// Keep their bytes stable across a rolling upgrade, including non-BMP text.
fn legacy_json(v: &Value) -> String {
    match v {
        Value::Array(values) => format!(
            "[{}]",
            values
                .iter()
                .map(legacy_json)
                .collect::<Vec<_>>()
                .join(", ")
        ),
        Value::Object(obj) => {
            let mut keys: Vec<_> = obj.keys().collect();
            keys.sort_unstable();
            format!(
                "{{{}}}",
                keys.iter()
                    .map(|k| format!("{}: {}", legacy_json(&json!(k)), legacy_json(&obj[*k])))
                    .collect::<Vec<_>>()
                    .join(", ")
            )
        }
        Value::String(_) => v
            .to_string()
            .encode_utf16()
            .map(|c| {
                if c >= 127 {
                    format!("\\u{c:04x}")
                } else {
                    (c as u8 as char).to_string()
                }
            })
            .collect(),
        Value::Number(n) if n.is_f64() => {
            let repr = format!("{:?}", n.as_f64().unwrap());
            if let Some((mantissa, exponent)) = repr.split_once('e')
                && let Ok(exp) = exponent.parse::<i32>()
            {
                format!("{mantissa}e{exp:+03}")
            } else {
                repr
            }
        }
        _ => v.to_string(),
    }
}

fn redact(value: &mut Value) {
    match value {
        Value::Array(items) => items.iter_mut().for_each(redact),
        Value::Object(obj) => {
            for (k, v) in obj {
                let name = k.to_ascii_lowercase();
                if [
                    "secret",
                    "password",
                    "token",
                    "key",
                    "credential",
                    "authorization",
                ]
                .iter()
                .any(|p| name.contains(p))
                {
                    *v = json!("***")
                } else {
                    redact(v)
                }
            }
        }
        _ => (),
    }
}
fn links(value: &mut Value, rights: &BTreeSet<String>, templates: &[String; 2]) {
    for node in value["nodes"].as_array_mut().into_iter().flatten() {
        for span in node["intervals"].as_array_mut().into_iter().flatten() {
            for (i, key, field, permission) in [
                (0, "trace_id", "trace_url", "traces.read"),
                (1, "attempt_id", "logs_url", "logs.read"),
            ] {
                let Some(id) = span[key].as_str() else {
                    continue;
                };
                let template = &templates[i];
                if rights.contains(permission)
                    && (32..=36).contains(&id.len())
                    && id.bytes().all(|c| matches!(c,b'0'..=b'9'|b'a'..=b'f'|b'-'))
                    && template.contains("{id}")
                {
                    let url = template.replace("{id}", id);
                    if url::Url::parse(&url)
                        .is_ok_and(|u| u.scheme() == "https" && u.host().is_some())
                    {
                        span[field] = json!(url);
                    }
                }
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn compatible_with_existing_receipts() {
        assert_eq!(
            legacy_json(&json!({"z":["🥒","é",true,null],"a":0.000001})),
            r#"{"a": 1e-06, "z": ["\ud83e\udd52", "\u00e9", true, null]}"#
        );
    }
    #[test]
    fn redacts_nested_fields() {
        let mut v = json!({"name":"ok","children":[{"apiKey":"secret","PASSWORD":"pw"}]});
        redact(&mut v);
        assert_eq!(
            v,
            json!({"name":"ok","children":[{"apiKey":"***","PASSWORD":"***"}]})
        );
    }
}
