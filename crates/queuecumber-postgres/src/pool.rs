use crate::{metrics::Histogram, tls::Tls};
use std::{
    fmt::Write,
    io::{Error, Result},
    sync::{
        Arc, Mutex,
        atomic::{AtomicU64, Ordering},
    },
    time::{Duration, Instant},
};
use tokio::{
    sync::{Semaphore, SemaphorePermit},
    task::JoinHandle,
    time::timeout,
};
use tokio_postgres::Client;

struct Connection {
    client: Client,
    driver: JoinHandle<()>,
    idle_since: Instant,
}
impl Drop for Connection {
    fn drop(&mut self) {
        self.driver.abort();
    }
}

/// A check-out is discarded unless explicitly returned after a complete response.
/// In particular, a cancelled future cannot put a busy session back into service.
pub(crate) struct Pool {
    dsn: Arc<str>,
    application: Option<&'static str>,
    idle: Mutex<Vec<Connection>>,
    slots: Semaphore,
    capacity: usize,
    active: AtomicU64,
    created: AtomicU64,
    reused: AtomicU64,
    discarded: AtomicU64,
    wait: Histogram,
}
pub(crate) struct Lease<'a> {
    pool: &'a Pool,
    connection: Option<Connection>,
    _permit: SemaphorePermit<'a>,
}
impl std::ops::Deref for Lease<'_> {
    type Target = Client;
    fn deref(&self) -> &Client {
        &self.connection.as_ref().unwrap().client
    }
}
impl std::ops::DerefMut for Lease<'_> {
    fn deref_mut(&mut self) -> &mut Client {
        &mut self.connection.as_mut().unwrap().client
    }
}
impl Lease<'_> {
    pub fn recycle(mut self) {
        if !self.is_closed() {
            let mut connection = self.connection.take().unwrap();
            connection.idle_since = Instant::now();
            self.pool.idle.lock().unwrap().push(connection);
        }
    }
}
impl Drop for Lease<'_> {
    fn drop(&mut self) {
        self.pool.active.fetch_sub(1, Ordering::Relaxed);
        if self.connection.is_some() {
            self.pool.discarded.fetch_add(1, Ordering::Relaxed);
        }
    }
}

impl Pool {
    pub fn metrics(out: &mut String, pools: &[(&str, &Self)]) {
        // Prometheus requires all samples in a metric family to be contiguous.
        type Read = fn(&Pool) -> u64;
        let series: [(&str, Read); 6] = [
            ("capacity", |p| p.capacity as u64),
            ("idle", |p| p.idle.lock().unwrap().len() as u64),
            ("active", |p| p.active.load(Ordering::Relaxed)),
            ("created_total", |p| p.created.load(Ordering::Relaxed)),
            ("reused_total", |p| p.reused.load(Ordering::Relaxed)),
            ("discarded_total", |p| p.discarded.load(Ordering::Relaxed)),
        ];
        for (suffix, read) in series {
            let kind = if suffix.ends_with("_total") {
                "counter"
            } else {
                "gauge"
            };
            writeln!(out, "# TYPE queuecumber_postgres_pool_{suffix} {kind}").unwrap();
            for (name, pool) in pools {
                writeln!(
                    out,
                    "queuecumber_postgres_pool_{suffix}{{pool=\"{name}\"}} {}",
                    read(pool)
                )
                .unwrap();
            }
        }
        out.push_str("# TYPE queuecumber_postgres_pool_wait_seconds histogram\n");
        for (name, pool) in pools {
            pool.wait
                .render(out, "queuecumber_postgres_pool_wait_seconds", "pool", name);
        }
    }

    pub fn new(dsn: Arc<str>, size: usize) -> Self {
        Self {
            dsn,
            application: None,
            idle: Mutex::new(Vec::new()),
            slots: Semaphore::new(size),
            capacity: size,
            active: AtomicU64::default(),
            created: AtomicU64::default(),
            reused: AtomicU64::default(),
            discarded: AtomicU64::default(),
            wait: Histogram::default(),
        }
    }
    pub fn named(mut self, application: &'static str) -> Self {
        self.application = Some(application);
        self
    }
    /// Leave no persistent sockets for a source registry without assignments.
    pub(crate) fn close_idle(&self) {
        self.idle.lock().unwrap().clear();
    }

    /// Release surplus connections after a burst. Keep the most recently
    /// returned connection warm for sparse traffic.
    pub(crate) fn trim_idle(&self, age: Duration) {
        let mut idle = self.idle.lock().unwrap();
        if let Some(newest) = idle.pop() {
            let now = Instant::now();
            idle.retain(|c| now.duration_since(c.idle_since) < age);
            idle.push(newest);
        }
    }

    pub async fn get(&self) -> Result<Lease<'_>> {
        let start = Instant::now();
        let permit = self.slots.acquire().await.map_err(Error::other)?;
        self.wait.record(start.elapsed());
        let cached = self.idle.lock().unwrap().pop().filter(|c| {
            if c.client.is_closed() {
                self.discarded.fetch_add(1, Ordering::Relaxed);
                return false;
            }
            true
        });
        let connection = match cached {
            Some(c) => {
                self.reused.fetch_add(1, Ordering::Relaxed);
                c
            }
            None => {
                let mut config = self
                    .dsn
                    .parse::<tokio_postgres::Config>()
                    .map_err(|_| Error::other("invalid PostgreSQL configuration"))?;
                if let Some(name) = self.application {
                    config.application_name(name);
                }
                let (client, conn) = timeout(Duration::from_secs(5), config.connect(Tls))
                    .await?
                    .map_err(|_| Error::other("PostgreSQL connection failed"))?;
                let driver = tokio::spawn(async move {
                    let _ = conn.await;
                });
                self.created.fetch_add(1, Ordering::Relaxed);
                Connection {
                    client,
                    driver,
                    idle_since: Instant::now(),
                }
            }
        };
        self.active.fetch_add(1, Ordering::Relaxed);
        Ok(Lease {
            pool: self,
            connection: Some(connection),
            _permit: permit,
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use tokio::io::{AsyncReadExt, AsyncWriteExt, DuplexStream};
    use tokio_postgres::{Config, NoTls, config::SslMode};

    // Simulate just the PostgreSQL startup exchange. The peer deliberately
    // leaves later queries unanswered so a cancelled lease can be observed.
    async fn handshake() -> (Connection, DuplexStream) {
        let (client, mut peer) = tokio::io::duplex(1024);
        let mut config = Config::new();
        config.user("test").ssl_mode(SslMode::Disable);
        let startup = async {
            let len = peer.read_u32().await.unwrap();
            let mut request = vec![0; len as usize - 4];
            peer.read_exact(&mut request).await.unwrap();
            peer.write_all(b"R\0\0\0\x08\0\0\0\0Z\0\0\0\x05I")
                .await
                .unwrap();
        };
        let (connected, _) = tokio::join!(config.connect_raw(client, NoTls), startup);
        let (client, driver) = connected.unwrap();
        let driver = tokio::spawn(async move {
            let _ = driver.await;
        });
        (
            Connection {
                client,
                driver,
                idle_since: Instant::now(),
            },
            peer,
        )
    }

    #[tokio::test]
    async fn trim_only_releases_surplus_idle_connections() {
        let pool = Pool::new("invalid".into(), 4);
        let (mut old, _first) = handshake().await;
        old.idle_since -= Duration::from_secs(30);
        let (fresh, _second) = handshake().await;
        let (active, _third) = handshake().await;
        pool.idle.lock().unwrap().extend([old, fresh, active]);
        let lease = pool.get().await.unwrap();
        pool.trim_idle(Duration::from_secs(15));
        assert_eq!(pool.idle.lock().unwrap().len(), 1);
        assert!(!lease.is_closed());
        lease.recycle();
        pool.trim_idle(Duration::from_secs(15));
        assert_eq!(pool.idle.lock().unwrap().len(), 2);
        pool.trim_idle(Duration::ZERO);
        assert_eq!(pool.idle.lock().unwrap().len(), 1);
        pool.get().await.unwrap().recycle();
    }

    #[tokio::test]
    async fn bounded_checkout_reuses_only_clean_sessions() {
        let pool = Pool::new("invalid".into(), 1);
        let (connection, mut peer) = handshake().await;
        pool.idle.lock().unwrap().push(connection);
        let lease = pool.get().await.unwrap();
        assert_eq!(pool.slots.available_permits(), 0);
        assert_eq!(pool.active.load(Ordering::Relaxed), 1);
        lease.recycle();
        assert_eq!(pool.active.load(Ordering::Relaxed), 0);
        assert_eq!(pool.idle.lock().unwrap().len(), 1);
        let lease = pool.get().await.unwrap();
        let query = async move { lease.simple_query("SELECT 1").await };
        {
            tokio::pin!(query);
            tokio::select! {
                _=&mut query=>panic!("query unexpectedly completed"),
                tag=peer.read_u8()=>assert_eq!(tag.unwrap(),b'Q'),
            }
        }
        let mut remainder = Vec::new();
        timeout(Duration::from_secs(1), peer.read_to_end(&mut remainder))
            .await
            .unwrap()
            .unwrap();
        assert!(pool.idle.lock().unwrap().is_empty());
        assert_eq!(pool.slots.available_permits(), 1);
        assert_eq!(pool.active.load(Ordering::Relaxed), 0);
        assert_eq!(pool.discarded.load(Ordering::Relaxed), 1);
        assert_eq!(pool.reused.load(Ordering::Relaxed), 2);
        let mut text = String::new();
        Pool::metrics(&mut text, &[("tasks", &pool)]);
        assert!(text.contains("queuecumber_postgres_pool_wait_seconds_count{pool=\"tasks\"} 2\n"));
        assert!(!text.contains("invalid"));
    }
}
