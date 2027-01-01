//! AMQP 0-9-1. Bound lengths before allocation and keep reads independent of ACKs.
use amq_protocol::{
    frame::{AMQPFrame as Frame, gen_frame, parse_frame},
    protocol::{AMQPClass as Class, basic, channel, connection, queue},
    types::{AMQPValue, ShortString},
};
use async_trait::async_trait;
use base64::{Engine, engine::general_purpose::STANDARD};
use queuecumber_core::sources::{SourceError::Permanent, *};
use serde_json::{Value, json};
use std::{
    sync::{
        Arc,
        atomic::{AtomicBool, Ordering},
    },
    time::{Duration, Instant},
};
use tokio::{
    io::{AsyncRead, AsyncReadExt, AsyncWrite, AsyncWriteExt, WriteHalf},
    net::TcpStream,
    sync::{Mutex, mpsc, oneshot},
    task::JoinHandle,
    time::{timeout, timeout_at},
};
use tokio_rustls::{
    TlsConnector,
    rustls::{
        ClientConfig, RootCertStore,
        pki_types::{CertificateDer, ServerName, pem::PemObject},
    },
};

use basic::AMQPMethod as B;
use channel::AMQPMethod as Ch;
use connection::AMQPMethod as C;
use queue::AMQPMethod as Q;

pub struct Rabbit;
const MAX_FRAME: u32 = 65536;
const IO: SourceError = SourceError::Disconnected;
const BAD: SourceError = Permanent("protocol");
const TLS: SourceError = Permanent("tls");
const TAG: &str = "queuecumber";
type R<T> = SourceResult<T>;
trait Duplex: AsyncRead + AsyncWrite + Unpin + Send {}
impl<T: AsyncRead + AsyncWrite + Unpin + Send> Duplex for T {}
type Stream = Box<dyn Duplex>;
type Writer = Arc<Mutex<WriteHalf<Stream>>>;

async fn write(w: &mut (impl AsyncWrite + Unpin), f: Frame) -> R<()> {
    let n = f.serialized_len().map_err(|_| BAD)? as usize;
    if n > MAX_FRAME as usize {
        return Err(BAD);
    }
    let mut buf = vec![0; n];
    gen_frame(&f)(buf.as_mut_slice().into()).map_err(|_| BAD)?;
    w.write_all(&buf).await.map_err(|_| IO)
}

async fn read(r: &mut (impl AsyncRead + Unpin), max: u32) -> R<Frame> {
    let mut h = [0; 7];
    r.read_exact(&mut h).await.map_err(|_| IO)?;
    let len = u32::from_be_bytes(h[3..].try_into().unwrap());
    if len > max.saturating_sub(8) {
        return Err(BAD);
    }
    let mut buf = vec![0; len as usize + 8];
    buf[..7].copy_from_slice(&h);
    r.read_exact(&mut buf[7..]).await.map_err(|_| IO)?;
    let (rest, frame) = parse_frame(buf.as_slice()).map_err(|_| BAD)?;
    if !rest.is_empty() {
        return Err(BAD);
    }
    frame.validate().map_err(|_| BAD)?;
    Ok(frame)
}
fn basic_frame(m: B) -> Frame {
    Frame::Method(1, Class::Basic(m))
}
fn connection_frame(m: C) -> Frame {
    Frame::Method(0, Class::Connection(m))
}
fn consume(q: ShortString) -> Frame {
    basic_frame(B::Consume(basic::Consume {
        queue: q,
        consumer_tag: TAG.into(),
        no_ack: false,
        ..Default::default()
    }))
}
async fn method(r: &mut Stream) -> R<Class> {
    loop {
        match read(r, MAX_FRAME).await? {
            Frame::Heartbeat => continue,
            Frame::Method(_, Class::Connection(C::Close(_))) => {
                return Err(Permanent("authentication"));
            }
            Frame::Method(_, Class::Channel(Ch::Close(_))) => return Err(Permanent("queue")),
            Frame::Method(_, m) => return Ok(m),
            _ => return Err(BAD),
        }
    }
}
async fn dial(p: &OpenParams<'_>) -> R<Stream> {
    let ep = p.endpoint;
    let local = ep["tls_profile"] == "local";
    if local && !p.allow_plain {
        return Err(TLS);
    }
    let host = ep["host"].as_str().ok_or(Permanent("endpoint"))?;
    let port = ep["port"]
        .as_u64()
        .and_then(|v| u16::try_from(v).ok())
        .ok_or(Permanent("endpoint"))?;
    let tcp = TcpStream::connect((host, port)).await.map_err(|_| IO)?;
    tcp.set_nodelay(true).map_err(|_| IO)?;
    if local {
        return Ok(Box::new(tcp));
    }
    let mut roots = RootCertStore::empty();
    if let Some(path) = p.tls_roots {
        let bytes = tokio::fs::read(path).await.map_err(|_| TLS)?;
        for cert in CertificateDer::pem_slice_iter(&bytes) {
            roots.add(cert.map_err(|_| TLS)?).map_err(|_| TLS)?;
        }
    } else {
        roots.extend(webpki_roots::TLS_SERVER_ROOTS.iter().cloned());
    }
    let cfg = ClientConfig::builder_with_provider(Arc::new(
        tokio_rustls::rustls::crypto::ring::default_provider(),
    ))
    .with_safe_default_protocol_versions()
    .map_err(|_| TLS)?
    .with_root_certificates(roots)
    .with_no_client_auth();
    let name = ServerName::try_from(host.to_owned()).map_err(|_| TLS)?;
    Ok(Box::new(
        TlsConnector::from(Arc::new(cfg))
            .connect(name, tcp)
            .await
            .map_err(|_| TLS)?,
    ))
}

async fn connect(p: OpenParams<'_>, secret: Secret) -> R<Arc<dyn Reader>> {
    if secret.username.contains('\0') || secret.password.contains('\0') {
        return Err(Permanent("authentication"));
    }
    let mut stream = dial(&p).await?;
    stream
        .write_all(b"AMQP\0\0\x09\x01")
        .await
        .map_err(|_| IO)?;
    let Class::Connection(C::Start(start)) = method(&mut stream).await? else {
        return Err(BAD);
    };
    if !start
        .mechanisms
        .as_bytes()
        .split(|b| *b == b' ')
        .any(|m| m == b"PLAIN")
    {
        return Err(Permanent("authentication"));
    }
    let mut capabilities = amq_protocol::types::FieldTable::default();
    capabilities.insert(
        "authentication_failure_close".into(),
        AMQPValue::Boolean(true),
    );
    capabilities.insert("consumer_cancel_notify".into(), AMQPValue::Boolean(true));
    let mut client_properties = amq_protocol::types::FieldTable::default();
    client_properties.insert("capabilities".into(), AMQPValue::FieldTable(capabilities));
    let auth = connection::StartOk {
        client_properties,
        mechanism: "PLAIN".into(),
        response: format!("\0{}\0{}", secret.username, secret.password).into(),
        locale: "en_US".into(),
    };
    write(&mut stream, connection_frame(C::StartOk(auth))).await?;
    let Class::Connection(C::Tune(tune)) = method(&mut stream).await? else {
        return Err(BAD);
    };
    let tune = tune.negotiate(&connection::TuneOk {
        channel_max: 1,
        frame_max: MAX_FRAME,
        heartbeat: 20,
    });
    let max = tune.frame_max;
    let beat = Duration::from_secs(u64::from(tune.heartbeat.max(1)));
    write(&mut stream, connection_frame(C::TuneOk(tune))).await?;
    write(
        &mut stream,
        connection_frame(C::Open(connection::Open {
            virtual_host: p.endpoint["virtual_host"]
                .as_str()
                .ok_or(Permanent("endpoint"))?
                .into(),
        })),
    )
    .await?;
    if !matches!(method(&mut stream).await?, Class::Connection(C::OpenOk(_))) {
        return Err(BAD);
    }
    write(
        &mut stream,
        Frame::Method(1, Class::Channel(Ch::Open(channel::Open {}))),
    )
    .await?;
    if !matches!(method(&mut stream).await?, Class::Channel(Ch::OpenOk(_))) {
        return Err(BAD);
    }
    let options = &p.source["options"];
    let q: ShortString = options["queue"].as_str().ok_or(Permanent("queue"))?.into();
    write(
        &mut stream,
        Frame::Method(
            1,
            Class::Queue(Q::Declare(queue::Declare {
                queue: q.clone(),
                passive: true,
                ..Default::default()
            })),
        ),
    )
    .await?;
    if !matches!(method(&mut stream).await?, Class::Queue(Q::DeclareOk(_))) {
        return Err(BAD);
    }
    // The supervisor budgets credits across all readers before assignment.
    let count = options["prefetch"]
        .as_u64()
        .unwrap_or(1)
        .min(p.credits.messages as u64)
        .min(u16::MAX as u64) as u16;
    if count == 0 || p.credits.bytes < usize::from(count) * super::json::MAX_BODY {
        return Err(Permanent("capacity"));
    }
    write(
        &mut stream,
        basic_frame(B::Qos(basic::Qos {
            prefetch_count: count,
            global: false,
        })),
    )
    .await?;
    if !matches!(method(&mut stream).await?, Class::Basic(B::QosOk(_))) {
        return Err(BAD);
    }
    write(&mut stream, consume(q.clone())).await?;
    if !matches!(method(&mut stream).await?, Class::Basic(B::ConsumeOk(_))) {
        return Err(BAD);
    }
    Ok(Arc::new(consume_stream(
        stream,
        p.assignment.connection_generation,
        max,
        beat,
        q,
        usize::from(count),
    )))
}
fn consume_stream(
    stream: Stream,
    gen_id: u64,
    max: u32,
    beat: Duration,
    q: ShortString,
    credits: usize,
) -> Consumer {
    let (mut r, w) = tokio::io::split(stream);
    let writer = Arc::new(Mutex::new(w));
    let (tx, rx) = mpsc::channel(credits);
    let (confirm, closed) = oneshot::channel();
    let alive = Arc::new(AtomicBool::new(true));
    let active = alive.clone();
    let heartbeat = writer.clone();
    let task = tokio::spawn(async move {
        let input = async {
            let mut building = None;
            loop {
                let frame = timeout(beat * 2, read(&mut r, max))
                    .await
                    .map_err(|_| IO)??;
                if matches!(frame, Frame::Method(0, Class::Connection(C::CloseOk(_)))) {
                    if active.load(Ordering::Acquire) {
                        return Err(BAD);
                    }
                    let _ = confirm.send(());
                    return Ok(());
                }
                if let Some(delivery) = assemble(&mut building, frame, gen_id)? {
                    tx.try_send(delivery).map_err(|_| BAD)?;
                }
            }
        };
        let pulse = async {
            loop {
                tokio::time::sleep(beat / 2).await;
                if write(&mut *heartbeat.lock().await, Frame::Heartbeat)
                    .await
                    .is_err()
                {
                    break;
                }
            }
        };
        tokio::select! {
            _ = input => {}
            _ = pulse => {}
        }
        active.store(false, Ordering::Release);
    });
    Consumer {
        writer,
        rx: Mutex::new(rx),
        closed: Mutex::new(closed),
        generation: gen_id,
        task,
        alive,
        queue: q,
    }
}

struct Assembly {
    delivery: Delivery,
    remaining: Option<u64>,
    oversize: bool,
}

fn header(v: &AMQPValue) -> Value {
    use AMQPValue::*;
    match v {
        Boolean(b) => json!(b),
        ShortShortInt(n) => json!(n),
        ShortShortUInt(n) => json!(n),
        ShortInt(n) => json!(n),
        ShortUInt(n) => json!(n),
        LongInt(n) => json!(n),
        LongUInt(n) => json!(n),
        LongLongInt(n) => json!(n),
        Timestamp(n) => json!(n),
        Float(n) => json!(n),
        Double(n) => json!(n),
        ShortString(s) => json!(s.as_str()),
        LongString(s) => match std::str::from_utf8(s.as_bytes()) {
            Ok(text) => json!(text),
            Err(_) => json!({"$binary":STANDARD.encode(s.as_bytes())}),
        },
        ByteArray(b) => json!({"$binary":STANDARD.encode(b.as_slice())}),
        FieldArray(arr) => Value::Array(arr.as_slice().iter().map(header).collect()),
        _ => Value::Null,
    }
}
fn assemble(part: &mut Option<Assembly>, frame: Frame, generation: u64) -> R<Option<Delivery>> {
    match frame {
        Frame::Heartbeat | Frame::Method(1, Class::Basic(B::CancelOk(_) | B::ConsumeOk(_))) => {
            return Ok(None);
        }
        Frame::Method(1, Class::Basic(B::Deliver(d))) if part.is_none() => {
            *part = Some(Assembly {
                remaining: None,
                oversize: false,
                delivery: Delivery {
                    body: vec![],
                    headers: json!({}),
                    routing_key: d.routing_key.as_str().into(),
                    record_id: None,
                    handle: DeliveryHandle {
                        generation,
                        native: Box::new(d.delivery_tag),
                    },
                },
            });
        }
        Frame::Header(1, h) => {
            let a = part.as_mut().ok_or(BAD)?;
            if a.remaining.is_some() {
                return Err(BAD);
            }
            a.remaining = Some(h.body_size);
            a.oversize = h.body_size > super::json::MAX_BODY as u64;
            if let Some(values) = h.properties.headers() {
                for (key, value) in values.inner() {
                    a.delivery.headers[key.as_str()] = json!([header(value)])
                }
            }
        }
        Frame::Body(1, b) => {
            let a = part.as_mut().ok_or(BAD)?;
            let n = a.remaining.ok_or(BAD)?;
            if b.is_empty() || b.len() as u64 > n {
                return Err(BAD);
            }
            a.remaining = Some(n - b.len() as u64);
            // Drain oversized frames into the invalid-message policy without allocating the body.
            if !a.oversize {
                a.delivery.body.extend_from_slice(&b)
            }
        }
        _ => return Err(IO),
    }
    Ok(if part.as_ref().is_some_and(|a| a.remaining == Some(0)) {
        part.take().map(|a| a.delivery)
    } else {
        None
    })
}

struct Consumer {
    task: JoinHandle<()>,
    writer: Writer,
    rx: Mutex<mpsc::Receiver<Delivery>>,
    closed: Mutex<oneshot::Receiver<()>>,
    generation: u64,
    alive: Arc<AtomicBool>,
    queue: ShortString,
}
impl Drop for Consumer {
    fn drop(&mut self) {
        self.task.abort();
    }
}
#[async_trait]
impl Reader for Consumer {
    async fn next(&self, budget: Credits) -> R<SourceEvent> {
        if budget.messages == 0 || budget.bytes < super::json::MAX_BODY {
            return Err(Permanent("capacity"));
        }
        self.rx
            .lock()
            .await
            .recv()
            .await
            .map(SourceEvent::Delivery)
            .ok_or(IO)
    }
    async fn pause(&self, _: ReadScope) -> R<()> {
        write(
            &mut *self.writer.lock().await,
            basic_frame(B::Cancel(basic::Cancel {
                consumer_tag: TAG.into(),
                nowait: false,
            })),
        )
        .await
    }
    async fn resume(&self, _: ReadScope) -> R<()> {
        write(&mut *self.writer.lock().await, consume(self.queue.clone())).await
    }
    async fn settle(&self, t: DeliveryHandle, r: Disposition) -> R<Settlement> {
        if t.generation != self.generation || !self.alive.load(Ordering::Acquire) {
            return Ok(Settlement::Lost);
        }
        let tag = *t.native.downcast::<u64>().map_err(|_| BAD)?;
        let m = match r {
            Disposition::Accepted | Disposition::Ignored => B::Ack(basic::Ack {
                delivery_tag: tag,
                multiple: false,
            }),
            Disposition::Rejected => B::Reject(basic::Reject {
                delivery_tag: tag,
                requeue: false,
            }),
            _ => return Ok(Settlement::Deferred),
        };
        let mut writer = self.writer.lock().await;
        // The channel may have closed while a heartbeat held the writer.
        if !self.alive.load(Ordering::Acquire) {
            return Ok(Settlement::Lost);
        }
        Ok(if write(&mut *writer, basic_frame(m)).await.is_ok() {
            Settlement::Confirmed
        } else {
            Settlement::Unknown
        })
    }
    async fn flush(&self, deadline: Instant) -> R<()> {
        timeout_at(deadline.into(), async {
            self.writer.lock().await.flush().await
        })
        .await
        .map_err(|_| IO)?
        .map_err(|_| IO)
    }
    async fn close(&self, deadline: Instant) -> R<()> {
        timeout_at(deadline.into(), async {
            self.alive.store(false, Ordering::Release);
            // One channel per connection. Connection.Close closes it and settles
            // all prior frames before RabbitMQ sends Connection.CloseOk.
            write(
                &mut *self.writer.lock().await,
                connection_frame(C::Close(connection::Close {
                    reply_code: 200,
                    ..Default::default()
                })),
            )
            .await?;
            (&mut *self.closed.lock().await).await.map_err(|_| IO)
        })
        .await
        .map_err(|_| IO)?
    }
}

#[async_trait]
impl SourceDriver for Rabbit {
    fn descriptor(&self) -> SourceDescriptor {
        SourceDescriptor {
            driver_id: "rabbitmq",
            settings_version: 1,
            options_schema: include_str!("../../contracts/rabbitmq-options.schema.json"),
            progress: Progress::Individual,
            pause: true,
            replay: true,
            grouped: false,
        }
    }
    fn validate(&self, source: &Value, endpoint: &Value) -> R<()> {
        super::driver::validate(source).map_err(|_| Permanent("plan"))?;
        if !endpoint["virtual_host"]
            .as_str()
            .is_some_and(|v| !v.is_empty() && v.len() <= 255 && !v.contains('\0'))
        {
            return Err(Permanent("endpoint"));
        }
        Ok(())
    }
    async fn open(
        &self,
        p: OpenParams<'_>,
        secret: Secret,
        deadline: Instant,
    ) -> R<Arc<dyn Reader>> {
        self.validate(p.source, p.endpoint)?;
        timeout_at(deadline.into(), connect(p, secret))
            .await
            .map_err(|_| IO)?
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    fn pair(generation: u64) -> (Consumer, tokio::io::DuplexStream) {
        let (client, server) = tokio::io::duplex(8192);
        (
            consume_stream(
                Box::new(client),
                generation,
                MAX_FRAME,
                Duration::from_secs(30),
                "q".into(),
                1,
            ),
            server,
        )
    }
    fn token(generation: u64, tag: u64) -> DeliveryHandle {
        DeliveryHandle {
            generation,
            native: Box::new(tag),
        }
    }
    #[tokio::test]
    async fn individual_settlements_do_not_cross_channels() {
        let (reader, mut peer) = pair(2);
        assert_eq!(
            reader.settle(token(1, 1), Disposition::Accepted).await,
            Ok(Settlement::Lost)
        );
        assert_eq!(
            reader.settle(token(2, 2), Disposition::Retryable).await,
            Ok(Settlement::Deferred)
        );
        for tag in [9, 1, 7] {
            assert_eq!(
                reader.settle(token(2, tag), Disposition::Accepted).await,
                Ok(Settlement::Confirmed)
            );
            assert!(
                matches!(read(&mut peer,MAX_FRAME).await.unwrap(),Frame::Method(1,Class::Basic(B::Ack(a))) if a.delivery_tag==tag && !a.multiple)
            );
        }
        assert_eq!(
            reader.settle(token(2, 2), Disposition::Rejected).await,
            Ok(Settlement::Confirmed)
        );
        assert!(
            matches!(read(&mut peer,MAX_FRAME).await.unwrap(),Frame::Method(1,Class::Basic(B::Reject(a))) if a.delivery_tag==2 && !a.requeue)
        );
    }

    #[tokio::test]
    async fn ac19_fence_while_waiting_for_writer_prevents_ack() {
        let (reader, _peer) = pair(1);
        let lock = reader.writer.lock().await;
        let pending = reader.settle(token(1, 5), Disposition::Accepted);
        tokio::pin!(pending);
        assert!(futures_util::poll!(&mut pending).is_pending());
        reader.alive.store(false, Ordering::Release);
        drop(lock);
        assert_eq!(pending.await, Ok(Settlement::Lost));
    }

    #[tokio::test]
    async fn ac26_plaintext_requires_consent_before_connecting() {
        let endpoint = json!({"host":"127.0.0.1","port":0,"tls_profile":"local"});
        let params = OpenParams {
            source: &Value::Null,
            endpoint: &endpoint,
            assignment: Assignment {
                reader_id: "main".into(),
                epoch: 1,
                connection_generation: 1,
                partition_epoch: None,
            },
            credits: Credits {
                messages: 1,
                bytes: super::super::json::MAX_BODY,
            },
            tls_roots: None,
            allow_plain: false,
        };
        assert_eq!(dial(&params).await.err(), Some(TLS));
    }

    #[tokio::test]
    async fn stalled_close_is_not_a_drain() {
        let (reader, _peer) = pair(1);
        assert!(
            reader
                .close(Instant::now() + Duration::from_millis(50))
                .await
                .is_err()
        );
    }
    #[tokio::test]
    async fn bounded_frames_reject_oversize_before_body_read() {
        let mut bytes = [3u8, 0, 1, 255, 255, 255, 255].as_slice();
        assert_eq!(read(&mut bytes, MAX_FRAME).await.err(), Some(BAD));
    }
}
