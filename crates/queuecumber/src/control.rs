//! Loopback gateway. Each configured target has a bounded, serial application
//! channel. Dropping an incomplete exchange also drops the child, so a late
//! reply can never be delivered to another principal.
use axum::{
    Json, Router,
    body::{Body, to_bytes},
    extract::{Request, State},
    http::{StatusCode, header},
    response::{IntoResponse, Response},
};
use serde_json::{Value, json};
use std::{
    collections::HashMap,
    env,
    future::poll_fn,
    io::{Error, Result},
    process::Stdio,
    sync::Arc,
    time::{Duration, Instant},
};
use tokio::{
    io::{AsyncBufReadExt, AsyncWriteExt, BufReader},
    process::{Child, ChildStdout, Command},
    sync::{Mutex, Semaphore, watch},
    time::{sleep, timeout},
};
use tokio_postgres::{AsyncMessage, NoTls};

pub async fn command(args: &[String]) -> Result<()> {
    if Command::new("python")
        .args(["-m", "queuecumber.cli"])
        .args(args)
        .status()
        .await?
        .success()
    {
        Ok(())
    } else {
        Err(Error::other("management command failed"))
    }
}

struct Bridge {
    child: Child,
    output: BufReader<ChildStdout>,
}
impl Bridge {
    fn new() -> Result<Self> {
        let mut child = Command::new("python")
            .args(["-u", "-m", "queuecumber.management"])
            .stdin(Stdio::piped())
            .stdout(Stdio::piped())
            .kill_on_drop(true)
            .spawn()?;
        let output = BufReader::new(child.stdout.take().unwrap());
        Ok(Self { child, output })
    }
    async fn exchange(&mut self, req: &Value) -> Result<Value> {
        let mut line = serde_json::to_vec(req)?;
        line.push(b'\n');
        self.child.stdin.as_mut().unwrap().write_all(&line).await?;
        line.clear();
        self.output.read_until(b'\n', &mut line).await?;
        Ok(serde_json::from_slice(&line)?)
    }
}
#[derive(Default)]
struct Channel(Mutex<Option<Bridge>>);
impl Channel {
    async fn call(&self, req: &Value) -> Result<Value> {
        let mut lock = self.0.lock().await;
        let mut worker = match lock.take() {
            Some(w) => w,
            None => Bridge::new()?,
        };
        let reply = timeout(Duration::from_secs(8), worker.exchange(req)).await??;
        *lock = Some(worker);
        Ok(reply)
    }
}

// Even values mean disconnected. Only a completed LISTEN starts an odd epoch.
type Epochs = HashMap<String, u64>;
struct Api {
    channels: HashMap<String, Channel>,
    changes: watch::Sender<Epochs>,
    slots: Arc<Semaphore>,
    rate: Mutex<(Instant, usize)>,
}

async fn listener(id: &str, dsn: &str, changes: &watch::Sender<Epochs>) -> Result<()> {
    let (client, mut conn) = tokio_postgres::connect(dsn, NoTls)
        .await
        .map_err(|_| Error::other("offline"))?;
    let mut listen = Box::pin(client.batch_execute("LISTEN qc_changes"));
    let mut active = false;
    loop {
        tokio::select! {
            result=&mut listen,if !active=>{
                result.map_err(|_|Error::other("offline"))?;
                active=true;
                changes.send_modify(|epochs|*epochs.entry(id.to_owned()).or_default()+=1);
            }
            msg=poll_fn(|cx|conn.poll_message(cx))=>match msg{
                Some(Ok(AsyncMessage::Notification(_)))=>changes.send_modify(|_|{}),
                Some(Ok(_))=>(),
                _=>return Err(Error::other("offline"))
            }
        }
    }
}

pub async fn serve() -> Result<()> {
    let port = env::var("QUEUECUMBER_UI_PORT")
        .unwrap_or_else(|_| "8170".into())
        .parse::<u16>()
        .map_err(Error::other)?;
    let socket = tokio::net::TcpListener::bind(("127.0.0.1", port)).await?;
    let config: HashMap<String, Value> =
        serde_json::from_str(&env::var("QUEUECUMBER_CLUSTERS").map_err(Error::other)?)?;
    let changes = watch::channel(Epochs::new()).0;
    let mut channels = HashMap::from([(String::new(), Channel::default())]);
    for (id, target) in config {
        let dsn = env::var(
            target["dsn_env"]
                .as_str()
                .ok_or(Error::other("invalid target"))?,
        )
        .map_err(Error::other)?;
        channels.insert(id.clone(), Channel::default());
        let tx = changes.clone();
        tokio::spawn(async move {
            loop {
                let _ = listener(&id, &dsn, &tx).await;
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
        channels,
        changes,
        slots: Arc::new(Semaphore::new(128)),
        rate: Mutex::new((Instant::now(), 0)),
    });
    let _dispatcher = if env::var_os("QUEUECUMBER_WEBHOOKS").is_some() {
        Some(
            Command::new("python")
                .args(["-m", "queuecumber.notifications"])
                .stdin(Stdio::piped())
                .kill_on_drop(true)
                .spawn()?,
        )
    } else {
        None
    };
    axum::serve(socket, Router::new().fallback(handle).with_state(api)).await
}

fn problem(status: StatusCode) -> Response {
    (status,Json(json!({"code":status.as_str(),"message":"request rejected","request_id":format!("{:08x}-0000-4000-8000-{:012x}",rand::random::<u32>(),rand::random::<u64>()>>16),"retryable":status.is_server_error()||status==429}))).into_response()
}
async fn handle(State(api): State<Arc<Api>>, request: Request) -> Response {
    let mut response = match dispatch(api, request).await {
        Ok(r) => r,
        Err(status) => problem(status),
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
    let channel = api.channels.get(&id).ok_or(StatusCode::NOT_FOUND)?;
    // Subscribe before the first read. watch coalesces bursts in constant space.
    let mut rx = api.changes.subscribe();
    if parts.uri.path().ends_with("/events") {
        let ready = rx.wait_for(|epochs| {
            if id.is_empty() {
                epochs.len() == api.channels.len() - 1 && epochs.values().all(|n| n % 2 == 1)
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
    let mut reply = channel
        .call(&req)
        .await
        .map_err(|_| StatusCode::SERVICE_UNAVAILABLE)?;
    if reply["stream"].is_array() {
        let stream = futures_util::stream::unfold(
            (api, id, req, rx, epoch, Some(reply), permit),
            |(api, id, req, mut rx, mut epoch, mut initial, permit)| async move {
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
                    let mut next = api.channels[&id].call(&req).await.ok()?;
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
                    (api, id, req, rx, epoch, Some(previous), permit),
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
