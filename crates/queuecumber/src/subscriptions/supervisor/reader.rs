//! One assignment stream owns one connection. Only a confirmed close can
//! release the assignment during a drain.
use super::*;
use std::result::Result;

enum Exit {
    Stop,
    Retry(&'static str),
    Failed(&'static str),
}

impl From<SourceError> for Exit {
    fn from(error: SourceError) -> Self {
        match error {
            SourceError::Disconnected => Self::Retry("disconnected"),
            SourceError::Permanent(code) => Self::Failed(code),
        }
    }
}

struct Session<'a> {
    runtime: &'a Runtime,
    assignments: watch::Receiver<Option<Lease>>,
    stop: watch::Receiver<bool>,
    reader: Option<Arc<dyn Reader>>,
    running_since: Instant,
}

impl Runtime {
    pub(super) async fn reader(
        &self,
        assignments: watch::Receiver<Option<Lease>>,
        stop: watch::Receiver<bool>,
    ) {
        let mut session = Session {
            runtime: self,
            assignments,
            stop,
            reader: None,
            running_since: Instant::now(),
        };
        session.run().await;
    }

    async fn status(
        &self,
        lease: &Lease,
        state: &str,
        opened: bool,
        cause: Option<&str>,
        delay: u64,
    ) -> Result<(), Exit> {
        let req = json!({
            "session": self.session, "token": lease.token(), "state": state,
            "opened": opened, "error": cause, "delay_ms": delay,
        });
        if control(&self.store, "status", req)
            .await
            .is_ok_and(|v| v == true)
        {
            Ok(())
        } else {
            Err(Exit::Stop)
        }
    }

    #[cfg(feature = "source-amqp")]
    async fn connect(&self, lease: &Lease) -> Result<Arc<dyn Reader>, Exit> {
        use crate::subscriptions::{amqp, credentials};
        let row = &lease.row;
        let rule = self
            .policy
            .binding(row, &self.queue)
            .ok_or(Exit::Failed("forbidden"))?;
        let _permit = self.open.acquire().await.map_err(|_| Exit::Stop)?;
        let _opening = Gauge::enter(&OPENING, 1);
        let secret = credentials::resolve(&self.policy, rule, row)
            .await
            .map_err(|err| {
                if err.code == "ProviderUnavailable" {
                    Exit::Retry("credentials")
                } else {
                    Exit::Failed("credentials")
                }
            })?;
        let params = OpenParams {
            source: &lease.program.plan["source"],
            endpoint: &row["config"]["endpoint"],
            assignment: Assignment {
                reader_id: "main".into(),
                epoch: lease.token()["epoch"].as_i64().ok_or(Exit::Stop)?,
                connection_generation: rand::random(),
                partition_epoch: None,
            },
            credits: credits(),
            tls_roots: rule.tls_roots.as_deref(),
            allow_plain: rule.allow_plain,
        };
        Ok(amqp::Rabbit
            .open(params, secret, Instant::now() + Duration::from_secs(10))
            .await?)
    }

    #[cfg(not(feature = "source-amqp"))]
    async fn connect(&self, _: &Lease) -> Result<Arc<dyn Reader>, Exit> {
        Err(Exit::Failed("unsupported"))
    }
}

impl Session<'_> {
    async fn run(&mut self) {
        let Some(mut lease) = self.assignments.borrow_and_update().clone() else {
            return;
        };
        let mut backoff = 500;
        while !*self.stop.borrow() {
            let Some(current) = self.assignments.borrow_and_update().clone() else {
                break;
            };
            if !current.valid() {
                break;
            }
            let changed = current.token() != lease.token();
            if changed && !current.compatible(&lease) {
                if !self.close().await {
                    return;
                }
                backoff = 500;
            }
            lease = current;
            match self.read(&lease, changed).await {
                Ok(()) => {}
                Err(Exit::Stop) => break,
                Err(Exit::Failed(code)) => {
                    count(&FAILED);
                    eprintln!(
                        "{}",
                        json!({
                            "event":"subscription_failed", "source":lease.token()["id"],
                            "revision":lease.token()["revision"], "code":code,
                        })
                    );
                    if self.close().await {
                        let _ = self
                            .runtime
                            .status(&lease, "FAILED", false, Some(code), 0)
                            .await;
                    }
                    return;
                }
                Err(Exit::Retry(code)) => {
                    // A broken transport can no longer confirm close. Drop it
                    // before reconnecting under the same assignment.
                    self.close().await;
                    if self.running_since.elapsed() >= Duration::from_secs(60) {
                        backoff = 500;
                        self.running_since = Instant::now();
                    }
                    let delay = rand::random_range(50..=backoff);
                    backoff = (backoff * 2).min(30_000);
                    if self.reconnect(&lease, code, delay).await.is_err() {
                        break;
                    }
                }
            }
        }
        if self.close().await {
            let _ = control(
                &self.runtime.store,
                "release",
                json!({
                    "session":self.runtime.session, "token":lease.token(),
                }),
            )
            .await;
        }
    }

    async fn reconnect(
        &mut self,
        lease: &Lease,
        code: &'static str,
        delay: u64,
    ) -> Result<(), Exit> {
        count(&RECONNECTS);
        self.runtime
            .status(lease, "RECONNECTING", false, Some(code), delay)
            .await?;
        tokio::select! {
            _ = self.stop.changed() => Err(Exit::Stop),
            _ = self.assignments.wait_for(|v| lease.replaced_by(v)) => Ok(()),
            _ = sleep(Duration::from_millis(delay)) => Ok(()),
        }
    }

    async fn read(&mut self, lease: &Lease, changed: bool) -> Result<(), Exit> {
        let opening = self.reader.is_none();
        if opening {
            self.runtime
                .status(lease, "STARTING", false, None, 0)
                .await?;
            let reader = tokio::select! {
                biased;
                _ = self.stop.changed() => return Err(Exit::Stop),
                _ = self.assignments.wait_for(|v| lease.replaced_by(v)) => return Ok(()),
                _ = tokio::time::sleep_until(lease.expires.into()) => return Err(Exit::Stop),
                result = self.runtime.connect(lease) => result?,
            };
            self.reader = Some(reader);
            self.running_since = Instant::now();
        }
        if opening || changed {
            self.runtime
                .status(lease, "RUNNING", opening, None, 0)
                .await?;
        }
        let reader = self.reader.as_deref().ok_or(Exit::Stop)?;
        let event = tokio::select! {
            biased;
            _ = self.stop.changed() => return Err(Exit::Stop),
            _ = self.assignments.changed() => return Ok(()),
            _ = tokio::time::sleep_until(lease.expires.into()) => return Ok(()),
            event = reader.next(credits()) => event?,
        };
        let SourceEvent::Delivery(delivery) = event else {
            return Err(Exit::Retry("disconnected"));
        };
        if *self.stop.borrow() {
            return Err(Exit::Stop);
        }
        self.check_lease(lease)?;
        count(&RECEIVED);
        self.deliver(lease, reader, delivery).await
    }

    async fn close(&mut self) -> bool {
        let Some(reader) = self.reader.take() else {
            return true;
        };
        let deadline = Instant::now() + Duration::from_secs(5);
        matches!(
            tokio::time::timeout_at(deadline.into(), async {
                reader.pause(ReadScope::All).await?;
                reader.flush(deadline).await?;
                reader.close(deadline).await
            })
            .await,
            Ok(Ok(()))
        )
    }

    fn check_lease(&self, lease: &Lease) -> Result<(), Exit> {
        if lease.replaced_by(&self.assignments.borrow()) {
            count(&FENCED);
            Err(Exit::Stop)
        } else {
            Ok(())
        }
    }

    async fn deliver(
        &self,
        lease: &Lease,
        reader: &dyn Reader,
        delivery: Delivery,
    ) -> Result<(), Exit> {
        let received = Instant::now();
        let _inflight = Gauge::enter(&INFLIGHT, 1);
        let _bytes = Gauge::enter(&INFLIGHT_BYTES, delivery.body.len() as u64);
        let program = lease.program.clone();
        let row = lease.row.clone();
        // Acquire before spawning to bound queued and running work together.
        // The channel-specific handle never leaves this reader.
        let permit = self
            .runtime
            .projections
            .clone()
            .acquire_owned()
            .await
            .map_err(|_| Exit::Stop)?;
        let projected = tokio::task::spawn_blocking(move || {
            let _permit = permit;
            let _active = Gauge::enter(&PROJECTING, 1);
            let Ok(body) = json::parse(&delivery.body, json::MAX_DEPTH, "body") else {
                return json!({"outcome":"invalid"});
            };
            let mut input = json!({
                "source_id": row["token"]["id"], "metadata": row["config"]["metadata"],
                "routing_key": delivery.routing_key,
            });
            input["headers"] = delivery.headers;
            input["body"] = body;
            program.project(&input)
        })
        .await
        .map_err(|_| Exit::Failed("projection"))?;

        let disposition = match projected["outcome"].as_str() {
            Some("ignore") if lease.program.plan["on_unmatched"] == "ack" => Disposition::Ignored,
            Some("ignore") => return Err(Exit::Failed("unmatched")),
            Some("signal") => self.dispatch(lease, &projected, received).await?,
            _ => {
                count(&INVALID_INPUT);
                lease.invalid_message("invalid")?
            }
        };
        let ack = !matches!(disposition, Disposition::Rejected);
        let counter = match disposition {
            Disposition::Accepted => &ACCEPTED,
            Disposition::Ignored => &IGNORED,
            Disposition::Rejected => &REJECTED,
            Disposition::Retryable | Disposition::Fenced => return Err(Exit::Stop),
        };
        self.check_lease(lease)?;
        let settlement = timeout(DB, reader.settle(delivery.handle, disposition)).await;
        if !matches!(settlement, Ok(Ok(Settlement::Confirmed))) {
            count(&UNKNOWN);
            return Err(Exit::Retry("disconnected"));
        }
        if ack {
            ACK.observe(received);
        }
        count(counter);
        Ok(())
    }

    async fn dispatch(
        &self,
        lease: &Lease,
        message: &Value,
        received: Instant,
    ) -> Result<Disposition, Exit> {
        let deadline = Instant::now() + lease.wait;
        let mut delay = Duration::from_millis(50);
        loop {
            self.check_lease(lease)?;
            let result = timeout(DB, self.runtime.store.dispatch(lease.token(), message)).await;
            let Ok(Ok(response)) = result else {
                count(&UNKNOWN);
                return Err(Exit::Retry("database"));
            };
            if response.is_number() {
                COMMIT.observe(received);
                commit_barrier().await?;
                return Ok(Disposition::Accepted);
            }
            match response.as_str() {
                Some("fenced") => {
                    count(&FENCED);
                    return Err(Exit::Stop);
                }
                Some("missing") if Instant::now() < deadline => {
                    if *self.stop.borrow() {
                        return Err(Exit::Stop);
                    }
                    sleep(delay.min(deadline.saturating_duration_since(Instant::now()))).await;
                    delay = (delay * 2).min(Duration::from_secs(1));
                }
                Some("missing") => return lease.invalid_message("missing"),
                Some("ambiguous") => return lease.invalid_message("ambiguous"),
                Some("conflict") => return lease.invalid_message("conflict"),
                Some("changed") => return lease.invalid_message("run_changed"),
                Some("denied") => return lease.invalid_message("denied"),
                Some("unavailable") => return lease.invalid_message("unavailable"),
                _ => return Err(Exit::Retry("database")),
            }
        }
    }
}

impl Lease {
    fn replaced_by(&self, current: &Option<Lease>) -> bool {
        current
            .as_ref()
            .is_none_or(|next| !next.valid() || next.token() != self.token())
    }

    fn invalid_message(&self, code: &'static str) -> Result<Disposition, Exit> {
        if self.program.plan["on_invalid"] == "reject" {
            Ok(Disposition::Rejected)
        } else {
            Err(Exit::Failed(code))
        }
    }
}

fn credits() -> Credits {
    Credits {
        messages: 1,
        bytes: json::MAX_BODY,
    }
}

async fn commit_barrier() -> Result<(), Exit> {
    if std::env::var_os("QC_TEST").is_none() {
        return Ok(());
    }
    let Some(dir) = std::env::var_os("QC_SUB_FAULT_DIR") else {
        return Ok(());
    };
    let dir = std::path::Path::new(&dir);
    if dir.join("after_commit").exists() {
        return Err(Exit::Retry("database"));
    }
    let barrier = dir.join("before_ack");
    if barrier.exists() {
        eprintln!("subscription commit barrier");
        while barrier.exists() {
            sleep(Duration::from_millis(20)).await;
        }
    }
    Ok(())
}
