//! Compile the same request schemas that the generated client uses.
use jsonschema::Validator;
use queuecumber_core::management::*;
use serde_json::{Value, json};
use std::io::Error;
use time::{OffsetDateTime, UtcOffset, format_description::well_known::Rfc3339};
use uuid::Uuid;

const BAD: Failure = failure(400, "INVALID_REQUEST");
struct Parameter {
    name: String,
    location: String,
    required: bool,
    kind: String,
    uuid: bool,
    validator: Validator,
}
pub struct Route {
    method: String,
    template: Vec<String>,
    pub operation: String,
    pub permission: String,
    parameters: Vec<Parameter>,
    body: Option<Validator>,
}

fn resolve<'a>(api: &'a Value, node: &'a Value) -> &'a Value {
    node["$ref"].as_str().map_or(node, |r| {
        api.pointer(r.strip_prefix('#').unwrap())
            .expect("local OpenAPI reference")
    })
}

pub fn routes() -> std::io::Result<Vec<Route>> {
    let api: Value = serde_saphyr::from_str(include_str!("../../../../contracts/openapi.yaml"))
        .map_err(Error::other)?;
    let validator = |schema: &Value| {
        let mut document = schema.clone();
        document["components"] = api["components"].clone();
        jsonschema::options()
            .should_validate_formats(true)
            .build(&document)
            .map_err(|e| Error::other(e.to_string()))
    };
    let mut routes = Vec::new();
    for (path, item) in api["paths"].as_object().unwrap() {
        if !path.starts_with("/api/") {
            continue;
        }
        for (verb, spec) in item.as_object().unwrap() {
            let Some(name) = spec["operationId"].as_str() else {
                continue;
            };
            let mut parameters = Vec::new();
            for node in [item, spec]
                .into_iter()
                .filter_map(|s| s["parameters"].as_array())
                .flatten()
            {
                let p = resolve(&api, node);
                let mut name = p["name"].as_str().unwrap().to_string();
                if p["in"] == "header" {
                    name.make_ascii_lowercase()
                }
                let schema = resolve(&api, &p["schema"]);
                parameters.push(Parameter {
                    name,
                    location: p["in"].as_str().unwrap().into(),
                    required: p["required"] == true,
                    kind: schema["type"].as_str().unwrap_or("").into(),
                    uuid: schema["format"] == "uuid",
                    validator: validator(&p["schema"])?,
                });
            }
            let body = spec
                .get("requestBody")
                .map(|b| validator(&resolve(&api, b)["content"]["application/json"]["schema"]))
                .transpose()?;
            routes.push(Route {
                method: verb.to_ascii_uppercase(),
                template: path.split('/').map(String::from).collect(),
                operation: name.into(),
                permission: spec["x-permission"]
                    .as_str()
                    .ok_or(Error::other("missing permission"))?
                    .into(),
                parameters,
                body,
            });
        }
    }
    Ok(routes)
}

pub fn parse<'a>(routes: &'a [Route], req: &Value) -> Outcome<(&'a Route, Value, Value)> {
    let parts: Vec<_> = req["path"].as_str().ok_or(BAD)?.split('/').collect();
    let route = routes
        .iter()
        .find(|r| {
            req["method"] == r.method
                && r.template.len() == parts.len()
                && r.template
                    .iter()
                    .zip(&parts)
                    .all(|(k, v)| k.starts_with('{') || k == v)
        })
        .ok_or(MISSING)?;
    let mut path = json!({});
    for (k, v) in route.template.iter().zip(parts) {
        if k.starts_with('{') {
            path[&k[1..k.len() - 1]] = json!(v);
        }
    }
    let raw = req["query"].as_str().unwrap_or_default();
    let mut q = json!({});
    if !raw.is_empty() {
        require(raw.split('&').all(|field| field.contains('=')), BAD)?;
        for (idx, (k, v)) in url::form_urlencoded::parse(raw.as_bytes()).enumerate() {
            require(
                idx < 20
                    && q.get(k.as_ref()).is_none()
                    && route
                        .parameters
                        .iter()
                        .any(|p| p.location == "query" && p.name == k),
                BAD,
            )?;
            q[k.as_ref()] = json!(v);
        }
    }
    for p in &route.parameters {
        let name = &p.name;
        let src = match p.location.as_str() {
            "query" => &q,
            "path" => &path,
            _ => &req["headers"],
        };
        let Some(raw) = src.get(name).and_then(Value::as_str) else {
            require(
                !p.required,
                if name == "x-csrf-token" { DENIED } else { BAD },
            )?;
            continue;
        };
        let value = match p.kind.as_str() {
            "integer" => json!(raw.parse::<i64>().map_err(|_| BAD)?),
            "boolean" => json!(raw.parse::<bool>().map_err(|_| BAD)?),
            _ => json!(raw),
        };
        require(p.validator.is_valid(&value), BAD)?;
        let value = if p.uuid {
            json!(Uuid::parse_str(raw).map_err(|_| BAD)?.to_string())
        } else {
            value
        };
        match p.location.as_str() {
            "query" => q[name] = value,
            "path" => path[name] = value,
            _ => (),
        }
    }
    let mut since = None;
    for name in ["since", "until"] {
        if let Some(raw) = q[name].as_str() {
            let stamp = OffsetDateTime::parse(raw, &Rfc3339)
                .map_err(|_| BAD)?
                .to_offset(UtcOffset::UTC);
            require(since.is_none_or(|s| s < stamp), BAD)?;
            since = Some(stamp);
            q[name] = json!(stamp.format(&Rfc3339).map_err(|_| BAD)?);
        }
    }
    Ok((route, path, q))
}

impl Route {
    pub fn decode(&self, req: &Value) -> Outcome<Value> {
        let raw = req["body"].as_str().unwrap_or_default();
        let Some(schema) = &self.body else {
            require(raw.is_empty(), BAD)?;
            return Ok(json!({}));
        };
        require(
            req["headers"]["content-type"]
                .as_str()
                .unwrap_or_default()
                .split(';')
                .next()
                == Some("application/json"),
            BAD,
        )?;
        let data: Value = serde_json::from_str(raw).map_err(|_| failure(400, "INVALID_FORMAT"))?;
        require(
            schema.is_valid(&data)
                && data
                    .get("reason")
                    .is_none_or(|s| s.as_str().is_some_and(|s| !s.trim().is_empty())),
            INVALID,
        )?;
        Ok(data)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn rejects_unknown_duplicate_and_malformed_fields() {
        let routes = routes().unwrap();
        assert_eq!(routes.len(), 33);
        for bad in [
            "&limit=201",
            "&limit=0",
            "&limit=1&limit=1",
            "&bad=1",
            "&cursor=foo",
            "&has_errors=ok",
            "&since=2026-01-01",
            "&since=2026-01-01T10:00:00Z&until=2026-01-01T09:00:00Z",
        ] {
            let req = json!({"method":"GET","path":"/api/v1/clusters/east/runs","query":format!("namespace=cloud&tenant_id=t{bad}")});
            assert!(
                matches!(parse(&routes, &req), Err(Failure { status: 400, .. })),
                "{bad}"
            );
        }
    }
}
