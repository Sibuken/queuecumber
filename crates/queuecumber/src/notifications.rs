//! Deliver only the public event summary to trusted destinations.
use queuecumber_core::Notifications;
use reqwest::{Client, Url};
use serde_json::json;
use std::{
    collections::HashMap,
    env,
    io::{Error, Result},
    sync::Arc,
    time::Duration,
};
use tokio::time::{sleep, timeout};

pub type Config = HashMap<String, HashMap<String, String>>;
pub fn config() -> Result<Config> {
    match env::var("QUEUECUMBER_WEBHOOKS") {
        Ok(value) => {
            serde_json::from_str(&value).map_err(|_| Error::other("invalid webhook configuration"))
        }
        Err(env::VarError::NotPresent) => Ok(Config::new()),
        Err(_) => Err(Error::other("invalid webhook configuration")),
    }
}
pub(crate) fn destination(value: &str) -> Option<Url> {
    let mut url = Url::parse(value).ok()?;
    if !url.username().is_empty()
        || url.password().is_some()
        || url.fragment().is_some()
        || url.host().is_none()
        || !(url.scheme() == "https"
            || (url.scheme() == "http" && url.host_str() == Some("127.0.0.1")))
    {
        return None;
    }
    url.set_query(None);
    Some(url)
}
pub async fn dispatch(
    cluster: String,
    allowed: HashMap<String, String>,
    db: Arc<dyn Notifications>,
    http: Client,
) {
    let names: Vec<_> = allowed.keys().cloned().collect();
    loop {
        let work = async {
            let Some(event) = db.claim(&names).await? else {
                return Ok::<_, Error>(());
            };
            let payload = json!({"cluster_id":cluster,"event_id":event.id,"kind":event.kind,"total":event.total});
            let success = match allowed.get(&event.destination).and_then(|v| destination(v)) {
                Some(url) => http
                    .post(url)
                    .timeout(Duration::from_secs(2))
                    .json(&payload)
                    .send()
                    .await
                    .is_ok_and(|r| r.status().is_success()),
                None => false,
            };
            db.complete(&event, success).await
        };
        let wait = if matches!(timeout(Duration::from_secs(10), work).await, Ok(Ok(()))) {
            100
        } else {
            1100
        };
        sleep(Duration::from_millis(wait)).await;
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn rejects_credentials_and_insecure_destinations() {
        for value in [
            "file:///tmp/x",
            "http://example.test/",
            "https://user:pw@example.test",
            "https://example.test/#secret",
        ] {
            assert!(destination(value).is_none());
        }
        assert!(destination("http://127.0.0.1:8174/").is_some());
        assert_eq!(
            destination("https://example.test/notify?key=hidden")
                .unwrap()
                .as_str(),
            "https://example.test/notify"
        );
    }
}
