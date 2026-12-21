//! Permit waits belong to one activity. Dropping this collection cancels all
//! outstanding storage calls on completion, executor exit, timeout or lease loss.
use super::{receive, required};
use crate::wire::{Empty, Envelope, Failure, PermitReply, PermitRequest, Token, check};
use futures_util::{StreamExt, future::BoxFuture, stream::FuturesUnordered};
use queuecumber_core::{
    Journal,
    journal::{Owner, Permit},
};
use std::{
    collections::HashMap,
    io::{Error, Result},
    sync::Arc,
    time::Duration,
};
use tokio::{
    io::AsyncWriteExt,
    net::UnixStream,
    sync::oneshot,
    time::{sleep, timeout},
};

async fn acquire<F: Future<Output = Result<Permit>>>(mut ask: impl FnMut() -> F) -> bool {
    loop {
        let delay = match timeout(Duration::from_millis(500), ask()).await {
            Ok(Ok(Permit::Granted)) => return true,
            Ok(Ok(Permit::Denied)) => return false,
            Ok(Ok(Permit::RetryAfter(d))) => {
                d.clamp(Duration::from_millis(1), Duration::from_secs(1))
            }
            _ => Duration::from_millis(250),
        };
        sleep(delay).await;
    }
}

#[derive(Default)]
pub(super) struct Pending<'a> {
    waits: FuturesUnordered<BoxFuture<'a, (String, bool)>>,
    stops: HashMap<String, Option<oneshot::Sender<()>>>,
}
impl<'a> Pending<'a> {
    pub fn request(
        &mut self,
        db: &'a dyn Journal,
        owner: &'a Owner,
        id: String,
        req: PermitRequest,
        cancelled: bool,
    ) -> Result<()> {
        let policy = required(req.policy)?;
        let key = required(req.key)?;
        check(!policy.is_empty() && !key.is_empty() && !self.stops.contains_key(&id))?;
        let (stop, stopped) = oneshot::channel();
        self.stops.insert(id.clone(), Some(stop));
        self.waits.push(Box::pin(async move {
            let granted = !cancelled
                && tokio::select! {
                    biased;
                    _=stopped=>false,
                    result=acquire(|| db.permit(owner, &id, &policy, &key))=>result,
                };
            (id, granted)
        }));
        Ok(())
    }
    pub fn cancel(&mut self, id: &str) {
        // Keep the ID reserved until its terminal reply is sent.
        if let Some(stop) = self.stops.get_mut(id) {
            stop.take();
        }
    }
    pub fn cancel_all(&mut self) {
        for stop in self.stops.values_mut() {
            stop.take();
        }
    }

    /// A ready permit must not restart a partially consumed length-prefixed frame.
    pub async fn read(
        &mut self,
        socket: &mut UnixStream,
        mut envelope: Envelope,
        token: &Token,
    ) -> Result<Envelope> {
        let (mut reader, mut writer) = socket.split();
        let incoming = timeout(Duration::from_secs(2), receive(&mut reader));
        tokio::pin!(incoming);
        loop {
            tokio::select! {
                result=&mut incoming=>{
                    let msg=result.map_err(|_|Error::other("Python loop heartbeat timeout"))??;
                    check(msg.executor_id==envelope.executor_id && msg.worker_session_id==envelope.worker_session_id)?;
                    return Ok(msg);
                }
                Some((id,granted))=self.waits.next(), if !self.waits.is_empty()=>{
                    self.stops.remove(&id);
                    envelope.correlation_id=Some(id);
                    envelope.permit_reply=Some(PermitReply {
                        token:Some(token.clone()),
                        granted:granted.then_some(Empty{}),
                        denied:(!granted).then(||Failure{code:Some("DENIED".into()),..Default::default()}),
                    });
                    writer.write_all(&envelope.frame()?).await?;
                }
            }
        }
    }
}

/// Permit waits across multiple concurrent activities in one executor.
/// Dropping this collection cancels all outstanding storage calls.
#[derive(Default)]
pub(super) struct MuxPermits {
    waits: FuturesUnordered<BoxFuture<'static, (String, Token, bool)>>,
    entries: HashMap<String, (String, Token, Option<oneshot::Sender<()>>)>,
}

impl MuxPermits {
    pub fn request(
        &mut self,
        db: Arc<dyn Journal>,
        owner: Owner,
        id: String,
        token: Token,
        req: PermitRequest,
        cancelled: bool,
    ) -> Result<()> {
        let policy = required(req.policy)?;
        let key = required(req.key)?;
        let owner_corr = owner.token.attempt_id.clone();
        check(!policy.is_empty() && !key.is_empty() && !self.entries.contains_key(&id))?;
        let (stop, stopped) = oneshot::channel();
        self.entries
            .insert(id.clone(), (owner_corr, token.clone(), Some(stop)));
        self.waits.push(Box::pin(async move {
            let granted = !cancelled
                && tokio::select! {
                    biased;
                    _ = stopped => false,
                    result = acquire(|| db.permit(&owner, &id, &policy, &key)) => result,
                };
            (id, token, granted)
        }));
        Ok(())
    }

    pub fn cancel(&mut self, id: &str, token: &Token) -> Result<()> {
        let Some((_, expected, stop)) = self.entries.get_mut(id) else {
            return Err(Error::other("unknown permit cancellation"));
        };
        check(expected == token)?;
        // Keep the ID reserved until its terminal reply is sent.
        stop.take();
        Ok(())
    }

    pub fn cancel_for(&mut self, owner_corr: &str) {
        for (entry_owner, _, stop) in self.entries.values_mut() {
            if entry_owner == owner_corr {
                stop.take();
            }
        }
    }

    pub fn is_empty(&self) -> bool {
        self.waits.is_empty()
    }

    pub async fn next(&mut self) -> Option<(String, Token, bool)> {
        let (id, token, granted) = self.waits.next().await?;
        self.entries.remove(&id);
        Some((id, token, granted))
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use tokio::io::AsyncReadExt;
    #[tokio::test]
    async fn ac404_transient_failure_and_wait_have_one_terminal_grant() {
        let mut calls = 0;
        assert!(
            acquire(|| {
                calls += 1;
                std::future::ready(match calls {
                    1 => Err(Error::other("unavailable")),
                    2 => Ok(Permit::RetryAfter(Duration::from_millis(1))),
                    _ => Ok(Permit::Granted),
                })
            })
            .await
        );
        assert_eq!(calls, 3);
        assert!(!acquire(|| async { Ok(Permit::Denied) }).await);
    }
    #[tokio::test]
    async fn ac404_permit_reply_preserves_partial_heartbeat() {
        let id = "00000000-0000-4000-8000-000000000001".to_owned();
        let base = Envelope {
            protocol_major: Some(crate::wire::MAJOR),
            correlation_id: Some(id.clone()),
            worker_session_id: Some(id.clone()),
            executor_id: Some(id.clone()),
            ..Default::default()
        };
        let mut pulse = base.clone();
        pulse.heartbeat = Some(crate::wire::Heartbeat {
            sequence: Some(1),
            ..Default::default()
        });
        let frame = pulse.frame().unwrap();
        let (mut client, mut worker) = UnixStream::pair().unwrap();
        client.write_all(&frame[..2]).await.unwrap();
        let mut pending = Pending::default();
        pending.waits.push(Box::pin(async move {
            tokio::task::yield_now().await;
            (id, true)
        }));
        let other = async {
            let len = client.read_u32().await.unwrap();
            let mut bytes = vec![0; len as usize];
            client.read_exact(&mut bytes).await.unwrap();
            let reply = Envelope::parse(&bytes).unwrap();
            assert!(reply.permit_reply.unwrap().granted.is_some());
            client.write_all(&frame[2..]).await.unwrap();
        };
        let token = Token::default();
        let (got, ()) = timeout(Duration::from_secs(3), async {
            tokio::join!(pending.read(&mut worker, base, &token), other)
        })
        .await
        .unwrap();
        assert_eq!(got.unwrap(), pulse);
    }
}
