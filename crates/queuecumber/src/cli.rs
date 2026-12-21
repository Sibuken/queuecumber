//! Management CLI. Session credentials are confined to this process.
use reqwest::{Client, Method, Response, header};
use serde_json::{Value, json};
use std::{
    collections::{HashMap, VecDeque},
    env,
    fs::File,
    io::{self, BufRead, Error, Result, Write},
    time::Duration,
};
use url::Url;

fn invalid() -> Error {
    Error::other("Check command arguments and API connection")
}
fn route(cmd: &str) -> Result<&'static str> {
    Ok(match cmd {
        "auth status" | "auth login" | "auth logout" => "session",
        "cluster list" => "clusters",
        "cluster watch" | "run watch" => "events",
        "workflow list" => "workflows",
        "run start" | "run list" => "runs",
        "run get" => "runs/{}",
        "run logs" => "runs/{}/attempts/{}/logs",
        "run history" => "runs/{}/history",
        "run graph" => "runs/{}/graph",
        "run input" => "runs/{}/input",
        "run result" => "runs/{}/result",
        "run cancel" => "runs/{}/cancel",
        "run review" => "runs/{}/review",
        "run rerun" => "runs/{}/reruns",
        "run signal" => "runs/{}/signals",
        "worker list" => "workers",
        "worker drain" => "workers/{}/drain",
        "deployment get" => "deployments/{}",
        "deployment activate" => "deployments/{}/activate",
        "review list" => "reviews",
        "audit list" => "audit",
        "queue list" => "queues",
        "limit list" => "limits",
        "schedule list" | "schedule apply" => "schedules",
        "schedule get" => "schedules/{}",
        "schedule pause" => "schedules/{}/pause",
        "schedule resume" => "schedules/{}/resume",
        "notification list" => "notifications",
        _ => return Err(invalid()),
    })
}

#[derive(Default)]
struct Args {
    opts: HashMap<String, String>,
    positional: VecDeque<String>,
}
impl Args {
    fn parse(args: &[String]) -> Result<Self> {
        let mut a = Self::default();
        let mut rest = args.iter();
        while let Some(x) = rest.next() {
            if x == "--json" {
                continue;
            }
            if let Some(key) = x.strip_prefix("--") {
                let key = key.replace('-', "_");
                let value = if key == "failed_only" {
                    "true".into()
                } else {
                    rest.next().ok_or_else(invalid)?.clone()
                };
                if a.opts.insert(key, value).is_some() {
                    return Err(invalid());
                }
            } else {
                a.positional.push_back(x.clone());
            }
        }
        Ok(a)
    }
    fn take(&mut self, key: &str) -> Result<String> {
        self.opts.remove(key).ok_or_else(invalid)
    }
    fn next(&mut self) -> Result<String> {
        self.positional.pop_front().ok_or_else(invalid)
    }
    fn json(&mut self, key: &str, input: &mut impl BufRead) -> Result<Value> {
        let path = self.take(key)?;
        if path == "-" {
            serde_json::from_reader(input).map_err(|_| invalid())
        } else {
            serde_json::from_reader(File::open(path).map_err(|_| invalid())?).map_err(|_| invalid())
        }
    }
    fn body(&mut self, cmd: &str, input: &mut impl BufRead) -> Result<Option<Value>> {
        if !matches!(
            cmd,
            "run start"
                | "run cancel"
                | "run rerun"
                | "run signal"
                | "run review"
                | "worker drain"
                | "deployment activate"
                | "schedule apply"
                | "schedule pause"
                | "schedule resume"
        ) {
            return Ok(None);
        }
        let mut body = json!({"reason":self.take("reason")?});
        match cmd {
            "run start" => {
                body["workflow"] = json!(self.next()?);
                body["version"] = json!(self.take("workflow_version")?);
                body["input"] = self.json("input_file", input)?;
            }
            "run rerun" => body["failed_only"] = json!(self.opts.remove("failed_only").is_some()),
            "run signal" => body["payload"] = self.json("input_file", input)?,
            "schedule apply" => {
                let mut definition = self.json("input_file", input)?;
                body.as_object_mut()
                    .unwrap()
                    .append(definition.as_object_mut().ok_or_else(invalid)?);
            }
            _ => {}
        }
        if self.opts.contains_key("result_file") {
            body["result"] = self.json("result_file", input)?;
        }
        for k in [
            "expected_generation",
            "expected_version",
            "expected_revision",
        ] {
            if let Some(value) = self.opts.remove(k) {
                body[k] = json!(value.parse::<i64>().map_err(|_| invalid())?);
            }
        }
        for k in [
            "decision",
            "step_id",
            "attempt_id",
            "effect_id",
            "error_code",
            "signal_id",
            "signal_type",
            "build_id",
        ] {
            if let Some(value) = self.opts.remove(k) {
                body[k] = json!(value)
            }
        }
        Ok(Some(body))
    }
}
struct Request {
    url: Url,
    method: Method,
    key: Option<String>,
    body: Option<Value>,
}
fn segment(url: &mut Url, value: &str) -> Result<()> {
    if matches!(value, "." | ".." | "") {
        return Err(invalid());
    }
    url.path_segments_mut().map_err(|_| invalid())?.push(value);
    Ok(())
}
fn plan(base: &Url, args: &[String], input: &mut impl BufRead) -> Result<Request> {
    let cmd = args.get(..2).ok_or_else(invalid)?.join(" ");
    let route = route(&cmd)?;
    let mut a = Args::parse(&args[2..])?;
    let mut url = base.clone();
    if !cmd.starts_with("auth ") && !cmd.starts_with("cluster ") {
        segment(&mut url, "clusters")?;
        segment(&mut url, &a.take("cluster")?)?;
    }
    if !cmd.starts_with("auth ") && cmd != "cluster list" {
        url.query_pairs_mut()
            .append_pair("namespace", &a.take("namespace")?);
    }
    if let Some(tenant) = a.opts.remove("tenant") {
        url.query_pairs_mut().append_pair("tenant_id", &tenant);
    }
    if cmd == "run watch" && !a.positional.is_empty() {
        url.query_pairs_mut().append_pair("run_id", &a.next()?);
    }
    if cmd == "run logs" {
        let attempt = a.take("attempt")?;
        a.positional.push_back(attempt);
    }
    for k in [
        "view",
        "state",
        "has_errors",
        "since",
        "until",
        "parent_run_id",
        "workflow",
        "cursor",
        "limit",
        "clusters",
    ] {
        if let Some(value) = a.opts.remove(k) {
            url.query_pairs_mut().append_pair(k, &value);
        }
    }
    let key = a.opts.remove("idempotency_key").filter(|s| !s.is_empty());
    let body = a.body(&cmd, input)?;
    if body.is_some() && key.is_none() {
        return Err(invalid());
    }
    for part in route.split('/') {
        if part == "{}" {
            segment(&mut url, &a.next()?)?;
        } else {
            segment(&mut url, part)?;
        }
    }
    if !a.opts.is_empty() || !a.positional.is_empty() {
        return Err(invalid());
    }
    let method = if cmd == "auth logout" {
        Method::DELETE
    } else if body.is_some() {
        Method::POST
    } else {
        Method::GET
    };
    Ok(Request {
        url,
        method,
        key,
        body,
    })
}

fn endpoint(api: &str) -> Result<Url> {
    let mut url = Url::parse(api).map_err(|_| invalid())?;
    if !url.username().is_empty()
        || url.password().is_some()
        || url.path() != "/"
        || url.query().is_some()
        || url.fragment().is_some()
        || url.host().is_none()
        || !(url.scheme() == "https"
            || url.scheme() == "http" && matches!(url.host_str(), Some("localhost" | "127.0.0.1")))
    {
        return Err(invalid());
    }
    url.set_path("/api/v1");
    Ok(url)
}

fn emit(value: &Value) -> Result<()> {
    let mut out = io::stdout().lock();
    writeln!(out, "{value}")?;
    out.flush()
}
async fn events(mut response: Response) -> Result<()> {
    let mut pending = Vec::new();
    let mut kind = String::new();
    while let Some(chunk) = response.chunk().await.map_err(|_| invalid())? {
        for piece in chunk.split_inclusive(|c| *c == b'\n') {
            pending.extend_from_slice(piece);
            if pending.len() > 8 << 20 {
                return Err(invalid());
            }
            if pending.last() != Some(&b'\n') {
                continue;
            }
            let line = std::str::from_utf8(&pending).map_err(|_| invalid())?;
            if let Some(name) = line.strip_prefix("event:") {
                kind = name.trim().to_owned();
            }
            if let Some(raw) = line.strip_prefix("data:") {
                let data: Value = serde_json::from_str(raw).map_err(|_| invalid())?;
                emit(&json!({"event":kind,"data":data}))?;
            }
            pending.clear();
        }
    }
    Err(invalid())
}

struct Session {
    http: Client,
    origin: String,
    key: String,
}
impl Session {
    async fn request(&mut self, request: Request, show: bool) -> Result<()> {
        let mut http = self
            .http
            .request(request.method, request.url)
            .header(header::ORIGIN, &self.origin)
            .header(header::CONTENT_TYPE, "application/json")
            .bearer_auth(&self.key);
        if let Some(key) = &request.key {
            http = http.header("idempotency-key", key);
        }
        if let Some(body) = request.body {
            http = http.json(&body);
        }
        let unknown = |_| {
            if let Some(key) = &request.key {
                eprintln!("Unknown outcome. Idempotency-Key {key}");
            }
            invalid()
        };
        let response = http.send().await.map_err(unknown)?;
        if response
            .headers()
            .get(header::CONTENT_TYPE)
            .and_then(|v| v.to_str().ok())
            .is_some_and(|s| s.starts_with("text/event-stream"))
        {
            return events(response).await;
        }
        let status = response.status();
        let mut data = response.json::<Value>().await.map_err(unknown)?;
        if !status.is_success() {
            let code = data["code"].as_str().unwrap_or("HTTP_ERROR");
            if code == "NO_CAPACITY" {
                eprintln!("no ready compatible capacity");
            }
            return Err(Error::other(code.to_owned()));
        }
        data.as_object_mut().ok_or_else(invalid)?.remove("csrf");
        if show {
            emit(&data)?;
        }
        Ok(())
    }
}

pub async fn command(args: &[String]) -> Result<()> {
    let api = env::var("QUEUECUMBER_API").unwrap_or_else(|_| "http://127.0.0.1:8170".into());
    let base = endpoint(&api)?;
    let mut args = args.to_vec();
    let mut input = io::stdin().lock();
    let key = if let Some(index) = args.iter().position(|v| v == "--token-stdin") {
        args.remove(index);
        let mut token = String::new();
        input.read_line(&mut token)?;
        token.trim().to_owned()
    } else {
        crate::backend::setting("QUEUECUMBER_API_KEY")?
    };
    let mut session = Session {
        http: Client::builder()
            .no_proxy()
            .redirect(reqwest::redirect::Policy::none())
            .connect_timeout(Duration::from_secs(12))
            .read_timeout(Duration::from_secs(12))
            .build()
            .map_err(|_| invalid())?,
        origin: env::var("QUEUECUMBER_ORIGIN").unwrap_or(api),
        key,
    };
    if args.get(..2).is_some_and(|v| v == ["auth", "login"]) {
        let mut url = base.clone();
        segment(&mut url, "session")?;
        session
            .request(
                Request {
                    url,
                    method: Method::GET,
                    key: None,
                    body: None,
                },
                true,
            )
            .await?;
        let mut line = String::new();
        while input.read_line(&mut line)? > 0 {
            let command: Vec<String> = serde_json::from_str(&line).map_err(|_| invalid())?;
            line.clear();
            session
                .request(plan(&base, &command, &mut input)?, true)
                .await?;
            if command.get(..2).is_some_and(|v| v == ["auth", "logout"]) {
                break;
            }
        }
        Ok(())
    } else {
        session.request(plan(&base, &args, &mut input)?, true).await
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    fn parse(args: &str) -> Result<Request> {
        let args = args
            .split_whitespace()
            .map(str::to_owned)
            .collect::<Vec<_>>();
        plan(
            &endpoint("http://127.0.0.1:8170")?,
            &args,
            &mut &b"{\"id\":7}"[..],
        )
    }
    #[test]
    fn scoped_reads_and_mutations() {
        let r = parse("run logs abc --cluster east --namespace cloud --tenant t --attempt xyz")
            .unwrap();
        assert_eq!(
            r.url.path(),
            "/api/v1/clusters/east/runs/abc/attempts/xyz/logs"
        );
        assert_eq!(r.url.query().unwrap(), "namespace=cloud&tenant_id=t");
        let s=parse("run start flow --cluster east --namespace cloud --workflow-version 1 --reason test --idempotency-key key --input-file -").unwrap();
        assert_eq!(s.method, Method::POST);
        assert_eq!(
            s.body.unwrap(),
            json!({"reason":"test","workflow":"flow","version":"1","input":{"id":7}})
        );
        assert_eq!(s.key.as_deref(), Some("key"));
        assert!(parse("worker drain id --cluster east --namespace cloud --reason test").is_err());
    }
    #[test]
    fn rejects_bad_origins_and_ambiguous_routes() {
        for value in [
            "https://user:pw@example.org",
            "http://example.org",
            "https://example.org/path",
            "file:///tmp/x",
        ] {
            assert!(endpoint(value).is_err());
        }
        assert!(parse("run get .. --namespace cloud --cluster demo").is_err());
        assert!(parse("run list --namespace a --namespace b --cluster demo").is_err());
    }
}
