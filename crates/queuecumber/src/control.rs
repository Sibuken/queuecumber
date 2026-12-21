//! Loopback management API. Every SSE refresh rechecks session and scope.
mod application;
mod auth;
mod contract;
mod dispatch;
use crate::backend;
use axum::{
    Json, Router,
    body::{Body, to_bytes},
    extract::{Request, State},
    http::{StatusCode, header},
    response::{IntoResponse, Response},
};
use queuecumber_core::management::*;
use serde_json::{Value, json};
use std::{
    collections::{BTreeSet, HashMap},
    env,
    io::{Error, Result},
    sync::Arc,
    time::{Duration, Instant},
};
use tokio::{
    sync::{Mutex, Semaphore, watch},
    time::{sleep, timeout},
};

#[derive(serde::Deserialize)]
struct Cluster {
    dsn_env: String,
    permissions: BTreeSet<String>,
}
impl Cluster {
    fn dsn(&self) -> Result<String> {
        backend::setting(&self.dsn_env)
            .map_err(|_| Error::other("missing cluster DSN, check dsn_env"))
    }
}
struct Target {
    dsn_env: String,
    hooks: Semaphore,
    journal: Arc<dyn JournalApi>,
    permissions: BTreeSet<String>,
}

// Even values mean disconnected. Only a completed LISTEN starts an odd epoch.
type Epochs = HashMap<String, u64>;
struct Api {
    targets: HashMap<String, Target>,
    routes: Vec<contract::Route>,
    cache: Arc<dyn ClusterCache>,
    trust: auth::Trust,
    registry: tokio::sync::OnceCell<Value>,
    links: [String; 2],
    changes: watch::Sender<Epochs>,
    slots: Arc<Semaphore>,
    rate: Mutex<(Instant, usize)>,
}

async fn listener(
    journal: &dyn JournalApi,
    id: &str,
    dsn: &str,
    changes: &watch::Sender<Epochs>,
) -> Result<()> {
    journal
        .changes(dsn, &mut |initial| {
            changes.send_modify(|epochs| {
                if initial {
                    *epochs.entry(id.to_owned()).or_default() += 1;
                }
            });
        })
        .await
}

pub async fn serve() -> Result<()> {
    let port = env::var("QUEUECUMBER_UI_PORT")
        .unwrap_or_else(|_| "8170".into())
        .parse::<u16>()
        .map_err(Error::other)?;
    let config: HashMap<String, Cluster> =
        serde_json::from_str(&crate::backend::setting("QUEUECUMBER_CLUSTERS")?)
            .map_err(|_| Error::other("invalid QUEUECUMBER_CLUSTERS"))?;
    let mut hooks = crate::notifications::config()?;
    let cache_dsn = match env::var("QUEUECUMBER_CACHE_DSN") {
        Ok(dsn) if !dsn.trim().is_empty() => dsn,
        Err(env::VarError::NotPresent) => {
            let first = config
                .keys()
                .min()
                .ok_or_else(|| Error::other("empty QUEUECUMBER_CLUSTERS"))?;
            config[first].dsn()?
        }
        _ => return Err(Error::other("invalid QUEUECUMBER_CACHE_DSN")),
    };
    let trust = auth::Trust::load(&config, port)?;
    let socket = tokio::net::TcpListener::bind(("127.0.0.1", port)).await?;
    let changes = watch::channel(Epochs::new()).0;
    let mut targets = HashMap::new();
    let backend = backend::configured()?;

    let http = reqwest::Client::builder()
        .no_proxy()
        .redirect(reqwest::redirect::Policy::none())
        .build()
        .map_err(Error::other)?;
    for (id, target) in config {
        let dsn = target.dsn()?;
        let journal = backend.views(dsn.clone())?;
        targets.insert(
            id.clone(),
            Target {
                dsn_env: target.dsn_env,
                hooks: Semaphore::new(4),
                journal: journal.clone(),
                permissions: target.permissions,
            },
        );
        if let Some(allowed) = hooks.remove(&id) {
            tokio::spawn(crate::notifications::dispatch(
                id.clone(),
                allowed,
                backend.webhooks(dsn.clone())?,
                http.clone(),
            ));
        }

        let tx = changes.clone();
        tokio::spawn(async move {
            loop {
                let _ = listener(journal.as_ref(), &id, &dsn, &tx).await;
                tx.send_if_modified(|epochs| {
                    if let Some(n) = epochs.get_mut(&id)
                        && *n % 2 == 1
                    {
                        *n += 1;
                        return true;
                    }
                    false
                });
                sleep(Duration::from_secs(1)).await;
            }
        });
    }
    let api = Arc::new(Api {
        targets,
        cache: backend.cache(cache_dsn)?,
        routes: contract::routes()?,
        trust,
        registry: tokio::sync::OnceCell::new(),
        links: ["QUEUECUMBER_TRACE_URL", "QUEUECUMBER_LOGS_URL"]
            .map(|k| env::var(k).unwrap_or_default()),
        changes,
        slots: Arc::new(Semaphore::new(128)),
        rate: Mutex::new((Instant::now(), 0)),
    });
    axum::serve(socket, Router::new().fallback(handle).with_state(api)).await
}

impl Api {
    async fn call(&self, req: &Value) -> Outcome<Value> {
        timeout(Duration::from_secs(8), self.process(req))
            .await
            .map_err(|_| OFFLINE)?
    }
}
fn problem(status: StatusCode, code: &str) -> Response {
    (status,Json(json!({"code":code,"message":code,"request_id":uuid::Uuid::new_v4().to_string(),"retryable":matches!(status.as_u16(),429|503)}))).into_response()
}
async fn handle(State(api): State<Arc<Api>>, request: Request) -> Response {
    let mut response = match dispatch(api, request).await {
        Ok(r) => r,
        Err(status) => problem(status, status.as_str()),
    };
    response
        .headers_mut()
        .insert(header::CACHE_CONTROL, "no-store".parse().unwrap());
    if matches!(response.status().as_u16(), 429 | 503) {
        response
            .headers_mut()
            .insert(header::RETRY_AFTER, "1".parse().unwrap());
    }
    response
}

async fn dispatch(api: Arc<Api>, request: Request) -> std::result::Result<Response, StatusCode> {
    if request.method() == axum::http::Method::GET && !request.uri().path().starts_with("/api/") {
        return Ok(crate::panel::serve(request.uri().path().to_owned()).await);
    }
    let permit = api
        .slots
        .clone()
        .try_acquire_owned()
        .map_err(|_| StatusCode::TOO_MANY_REQUESTS)?;
    {
        let mut rate = api.rate.lock().await;
        if rate.0.elapsed() >= Duration::from_secs(1) {
            *rate = (Instant::now(), 0);
        }
        rate.1 += 1;
        if rate.1 > 200 {
            return Err(StatusCode::TOO_MANY_REQUESTS);
        }
    }
    let (parts, body) = request.into_parts();
    let mut headers = HashMap::new();
    for (name, value) in &parts.headers {
        if headers
            .insert(
                name.as_str(),
                value.to_str().map_err(|_| StatusCode::BAD_REQUEST)?,
            )
            .is_some()
        {
            return Err(StatusCode::BAD_REQUEST);
        }
    }
    let bytes = timeout(Duration::from_secs(5), to_bytes(body, 1 << 20))
        .await
        .map_err(|_| StatusCode::REQUEST_TIMEOUT)?
        .map_err(|_| StatusCode::PAYLOAD_TOO_LARGE)?;
    let req = json!({"method":parts.method.as_str(),"path":parts.uri.path(),"query":parts.uri.query().unwrap_or_default(),"headers":headers,"body":std::str::from_utf8(&bytes).map_err(|_|StatusCode::BAD_REQUEST)?});
    let id = parts
        .uri
        .path()
        .strip_prefix("/api/v1/clusters/")
        .unwrap_or_default()
        .split('/')
        .next()
        .unwrap()
        .to_owned();
    if !id.is_empty() && !api.targets.contains_key(&id) {
        return Ok(problem(StatusCode::NOT_FOUND, "NOT_FOUND"));
    }
    // Subscribe before the first read. watch coalesces bursts in constant space.
    let mut rx = api.changes.subscribe();
    if parts.uri.path().ends_with("/events") {
        let ready = rx.wait_for(|epochs| {
            if id.is_empty() {
                epochs.len() == api.targets.len() && epochs.values().all(|n| n % 2 == 1)
            } else {
                epochs.get(&id).is_some_and(|n| n % 2 == 1)
            }
        });
        // Offline members must not prevent the aggregate from serving other targets.
        if timeout(Duration::from_millis(750), ready).await.is_err() && !id.is_empty() {
            return Err(StatusCode::SERVICE_UNAVAILABLE);
        }
    }
    let epoch = rx.borrow_and_update().clone();
    let mut reply = match api.call(&req).await {
        Ok(reply) => reply,
        Err(e) => {
            return Ok(problem(
                StatusCode::from_u16(e.status).unwrap_or(StatusCode::INTERNAL_SERVER_ERROR),
                e.code,
            ));
        }
    };
    if reply["stream"].is_array() {
        let stream = futures_util::stream::unfold(
            (api, req, rx, epoch, Some(reply), permit),
            |(api, req, mut rx, mut epoch, mut initial, permit)| async move {
                let mut chunk = String::new();
                let mut previous = initial.take()?;
                if !previous["sent"].as_bool().unwrap_or(false) {
                    for scope in previous["stream"].as_array()? {
                        write_event(&mut chunk, "snapshot", scope);
                    }
                    previous["sent"] = json!(true);
                } else {
                    let _ = timeout(Duration::from_secs(1), rx.changed()).await;
                    sleep(Duration::from_millis(50)).await;
                    let next_epoch = rx.borrow_and_update().clone();
                    let mut next = api.call(&req).await.ok()?;
                    for scope in next["stream"].as_array()? {
                        let cluster = scope["cluster_id"].as_str()?;
                        let continuous = epoch.get(cluster) == next_epoch.get(cluster);
                        let old = previous["stream"]
                            .as_array()?
                            .iter()
                            .find(|x| x["cluster_id"] == scope["cluster_id"])?;
                        if scope["items"] == old["items"]
                            && scope["available"] == old["available"]
                            && continuous
                        {
                            continue;
                        }
                        let mut msg = scope.clone();
                        msg.as_object_mut()?.remove("items");
                        let items = scope["items"].as_array()?;
                        if continuous
                            && scope["available"] == old["available"]
                            && items.len() == 1
                            && old["items"][0]["run_id"] == items[0]["run_id"]
                            && old["items"][0]["revision"].as_u64()? + 1
                                == items[0]["revision"].as_u64()?
                        {
                            msg["run_id"] = items[0]["run_id"].clone();
                            msg["revision"] = items[0]["revision"].clone();
                            write_event(&mut chunk, "changed", &msg);
                        } else {
                            write_event(&mut chunk, "reset", &msg);
                            write_event(&mut chunk, "snapshot", scope);
                        }
                    }
                    epoch = next_epoch;
                    next["sent"] = json!(true);
                    previous = next;
                }
                if chunk.is_empty() {
                    chunk.push_str(": alive\n\n")
                }
                Some((
                    Ok::<_, Error>(chunk),
                    (api, req, rx, epoch, Some(previous), permit),
                ))
            },
        );
        return Ok((
            [
                (header::CONTENT_TYPE, "text/event-stream"),
                ("x-accel-buffering".parse().unwrap(), "no"),
            ],
            Body::from_stream(stream),
        )
            .into_response());
    }
    let status = StatusCode::from_u16(reply["status"].as_u64().unwrap_or(503) as u16).unwrap();
    let mut response = (status, Json(reply["body"].take())).into_response();
    if let Some(cookie) = reply["cookie"].as_str() {
        response
            .headers_mut()
            .insert(header::SET_COOKIE, cookie.parse().unwrap());
    }
    Ok(response)
}
fn write_event(out: &mut String, kind: &str, data: &Value) {
    out.push_str(&format!("event: {kind}\ndata: {data}\n\n"));
}
