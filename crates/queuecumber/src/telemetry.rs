//! A dedicated stream separates best-effort events from executor control.
mod buffers;
use buffers::Buffers;
use queuecumber_core::LogSink;
use serde_json::{Value, json};
use std::{
    io::{Error, Result, Write},
    os::{fd::AsRawFd, unix::net::UnixStream as Pair},
    sync::{
        Arc, Mutex, OnceLock,
        mpsc::{SyncSender, sync_channel},
    },
    time::Duration,
};
use tokio::{
    io::AsyncReadExt,
    net::UnixStream,
    process::Command,
    sync::{Notify, mpsc},
};

const EVENTS: &str = "QUEUECUMBER_TELEMETRY_FD";
const MAX_FRAME: usize = 64 * 1024;

fn stream(cmd: &mut Command, key: &str) -> Result<(UnixStream, Pair)> {
    let (parent, child) = Pair::pair()?;
    parent.set_nonblocking(true)?;
    let fd = child.as_raw_fd();
    cmd.env(key, fd.to_string());
    // SAFETY: fcntl is async-signal-safe. Only the child changes its own
    // descriptor table, and the caller keeps the socket alive until spawn.
    unsafe {
        cmd.pre_exec(move || {
            if libc::fcntl(fd, libc::F_SETFD, 0) == -1 {
                return Err(Error::last_os_error());
            }
            Ok(())
        });
    }
    Ok((UnixStream::from_std(parent)?, child))
}

fn stdout(row: Value) -> bool {
    static OUTPUT: OnceLock<SyncSender<Value>> = OnceLock::new();
    OUTPUT
        .get_or_init(|| {
            let (tx, rx) = sync_channel(2048);
            std::thread::spawn(move || {
                for event in rx {
                    if writeln!(std::io::stdout(), "{event}").is_err() {
                        break;
                    }
                }
            });
            tx
        })
        .try_send(row)
        .is_ok()
}

pub fn attach(
    cmd: &mut Command,
    db: Option<Arc<dyn LogSink>>,
    print: bool,
) -> Result<Option<Pair>> {
    cmd.env_remove(EVENTS);
    // A worker without a journal sink still needs the stream for stdout and spans.
    if db.is_none() && !print {
        return Ok(None);
    }
    let (input, child) = stream(cmd, EVENTS)?;
    let traces = std::env::var("OTEL_EXPORTER_OTLP_TRACES_ENDPOINT")
        .ok()
        .and_then(|v| crate::notifications::destination(&v))
        .map(|url| {
            let (tx, rx) = mpsc::channel(64);
            tokio::spawn(export(rx, url));
            tx
        });
    tokio::spawn(async move {
        let Some(db) = db.filter(|sink| sink.stores_logs()) else {
            let _ = read(input, None, traces, print).await;
            return;
        };
        let buffers = Mutex::new(Buffers::default());
        let full = Notify::new();
        let (done, mut closed) = tokio::sync::oneshot::channel();
        let receive = async {
            let _ = read(input, Some((&buffers, &full)), traces, print).await;
            let _ = done.send(());
        };
        let persist = async {
            loop {
                tokio::select! {
                    _ = tokio::time::sleep(Duration::from_millis(150)) => {},
                    _ = full.notified() => {},
                    _ = &mut closed => break,
                }
                buffers::flush(&buffers, db.as_ref()).await;
            }
            buffers::flush(&buffers, db.as_ref()).await;
        };
        tokio::join!(receive, persist);
    });
    Ok(Some(child))
}

async fn read(
    mut input: UnixStream,
    storage: Option<(&Mutex<Buffers>, &Notify)>,
    traces: Option<mpsc::Sender<Value>>,
    print: bool,
) -> Result<()> {
    loop {
        let n = input.read_u32().await? as usize;
        if !(1..=MAX_FRAME).contains(&n) {
            return Err(Error::other("invalid telemetry frame"));
        }
        let mut bytes = vec![0; n];
        input.read_exact(&mut bytes).await?;
        let mut event: Value = serde_json::from_slice(&bytes)?;
        if event.get("start_ns").is_some() {
            if let Some(tx) = &traces {
                let _ = tx.try_send(event);
            }
            continue;
        }
        let Some((buffers, full)) = storage else {
            if print && event.get("gap").is_none() {
                event["entry_id"] = json!(uuid::Uuid::new_v4().simple().to_string());
                stdout(event);
            }
            continue;
        };
        let flush = if let Some(id) = event["gap"].as_str() {
            buffers.lock().unwrap().record(id, None, true)
        } else {
            let id = event["attempt_id"]
                .as_str()
                .ok_or_else(|| Error::other("missing attempt"))?
                .to_owned();
            event["entry_id"] = json!(uuid::Uuid::new_v4().simple().to_string());
            let row = json!({"entry_id":event["entry_id"],"timestamp":event["timestamp"],"level":event["level"],"message":event["message"]});
            let gap = print && !stdout(event);
            buffers.lock().unwrap().record(&id, Some(row), gap)
        };
        if flush {
            full.notify_one();
            // Give the writer a turn even when the input socket stays readable.
            tokio::task::yield_now().await;
        }
    }
}

fn span(event: &Value) -> Option<Value> {
    let trace = event["trace_id"].as_str()?;
    let previous = event["previous"].as_str()?;
    let links = if previous.is_empty() {
        json!([])
    } else {
        json!([{"traceId":previous,"spanId":previous.get(16..32)?}])
    };
    let attributes = [
        "run_id",
        "attempt_id",
        "handler",
        "step_id",
        "number",
        "trace_id",
    ]
    .map(|key| {
        let value = &event[key];
        let text = value
            .as_str()
            .map(str::to_owned)
            .unwrap_or_else(|| value.to_string());
        json!({"key":key,"value":{"stringValue":text}})
    });
    Some(json!({
        "traceId":trace,"spanId":trace.get(16..32)?,
        "name":if event["step_id"]=="" {"activation"}else{"activity"},
        "startTimeUnixNano":event["start_ns"].as_u64()?.to_string(),
        "endTimeUnixNano":event["end_ns"].as_u64()?.to_string(),
        "kind":1,"links":links,"attributes":attributes
    }))
}
async fn export(mut input: mpsc::Receiver<Value>, url: reqwest::Url) {
    let Ok(client) = reqwest::Client::builder()
        .no_proxy()
        .redirect(reqwest::redirect::Policy::none())
        .timeout(Duration::from_secs(1))
        .build()
    else {
        return;
    };
    while let Some(event) = input.recv().await {
        let Some(span) = span(&event) else { continue };
        let body = json!({"resourceSpans":[{"scopeSpans":[{"scope":{"name":"queuecumber"},"spans":[span]}]}]});
        let _ = client.post(url.clone()).json(&body).send().await;
    }
}
