use crate::tls::Tls;
use std::{
    io::{Error, Result},
    sync::{Arc, Mutex},
    time::Duration,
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
}
pub(crate) struct Lease<'a> {
    pool: &'a Pool,
    connection: Connection,
    _permit: SemaphorePermit<'a>,
}
impl std::ops::Deref for Lease<'_> {
    type Target = Client;
    fn deref(&self) -> &Client {
        &self.connection.client
    }
}
impl std::ops::DerefMut for Lease<'_> {
    fn deref_mut(&mut self) -> &mut Client {
        &mut self.connection.client
    }
}
impl Lease<'_> {
    pub fn recycle(self) {
        if !self.is_closed() {
            self.pool.idle.lock().unwrap().push(self.connection);
        }
    }
}
impl Pool {
    pub fn new(dsn: Arc<str>, size: usize) -> Self {
        Self {
            dsn,
            application: None,
            idle: Mutex::new(Vec::new()),
            slots: Semaphore::new(size),
        }
    }
    pub fn named(mut self, application: &'static str) -> Self {
        self.application = Some(application);
        self
    }
    pub async fn get(&self) -> Result<Lease<'_>> {
        let permit = self.slots.acquire().await.map_err(Error::other)?;
        let cached = self
            .idle
            .lock()
            .unwrap()
            .pop()
            .filter(|c| !c.client.is_closed());
        let connection = match cached {
            Some(c) => c,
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
                Connection { client, driver }
            }
        };
        Ok(Lease {
            pool: self,
            connection,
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
        (Connection { client, driver }, peer)
    }

    #[tokio::test]
    async fn bounded_checkout_reuses_only_clean_sessions() {
        let pool = Pool::new("invalid".into(), 1);
        let (connection, mut peer) = handshake().await;
        pool.idle.lock().unwrap().push(connection);
        let lease = pool.get().await.unwrap();
        assert_eq!(pool.slots.available_permits(), 0);
        lease.recycle();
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
    }
}
