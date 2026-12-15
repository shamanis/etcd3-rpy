//! The client of the core: connects to etcd, performs KV operations and
//! starts watch streams.
//!
//! The connection is lazy, as the client crate builds it: `connect` only
//! validates and parses, and the first operation reports a dead etcd as
//! [`Error::Unavailable`]. Methods take `&self` and clone the cheap
//! underlying sub-client per call, so one client object serves concurrent
//! tasks and threads. Closing drops the underlying client; operations in
//! flight finish on their clones.

use std::sync::Mutex;
use std::sync::atomic::{AtomicBool, Ordering};

use etcd_client;
use etcd_client::Client as CrateClient;

use crate::error::Error;
use crate::model::{KeyValue, PutResponse};
use crate::process::ProcessGuard;
use crate::stream::EventStream;

/// A connection to etcd.
pub struct Client {
    inner: Mutex<Option<CrateClient>>,
    guard: ProcessGuard,
    closed: AtomicBool,
}

impl Client {
    /// Open a connection to one or more etcd endpoints.
    ///
    /// No traffic happens here: the endpoints are validated and parsed, and
    /// the actual connection is established by the first operation. When
    /// etcd is unreachable at that moment the operation returns
    /// [`Error::Unavailable`]; the same client keeps working once etcd is
    /// back, without reconnecting by hand.
    ///
    /// # Errors
    /// An empty endpoint list or an unparsable address is an
    /// [`Error::InvalidArgument`].
    pub async fn connect(endpoints: &[&str]) -> Result<Self, Error> {
        if endpoints.is_empty() {
            return Err(Error::InvalidArgument(
                "at least one endpoint address is required".to_string(),
            ));
        }
        let inner = CrateClient::connect(endpoints.to_vec(), None).await?;
        Ok(Self {
            inner: Mutex::new(Some(inner)),
            guard: ProcessGuard::new(),
            closed: AtomicBool::new(false),
        })
    }

    /// Store a key-value pair.
    ///
    /// # Errors
    /// An empty key is an [`Error::InvalidArgument`] raised before anything
    /// is sent; failures of etcd map per the error module.
    pub async fn put(
        &self,
        key: impl Into<Vec<u8>>,
        value: impl Into<Vec<u8>>,
    ) -> Result<PutResponse, Error> {
        let key = key.into();
        self.check_usable()?;
        if key.is_empty() {
            return Err(Error::InvalidArgument(
                "the key must not be empty".to_string(),
            ));
        }
        let mut kv = self.kv_client()?;
        let response = kv.put(key, value, None).await?;
        Ok(PutResponse::from(response))
    }

    /// Read one key, returning `None` when it does not exist.
    ///
    /// A point read matches at most one pair; ranged reads arrive with the
    /// KV sub-API change.
    ///
    /// # Errors
    /// An empty key is an [`Error::InvalidArgument`] raised before anything
    /// is sent.
    pub async fn get(&self, key: impl Into<Vec<u8>>) -> Result<Option<KeyValue>, Error> {
        let key = key.into();
        self.check_usable()?;
        if key.is_empty() {
            return Err(Error::InvalidArgument(
                "the key must not be empty".to_string(),
            ));
        }
        let mut kv = self.kv_client()?;
        let response = kv.get(key, Some(etcd_client::GetOptions::new())).await?;
        Ok(response.kvs().first().map(KeyValue::from))
    }

    /// Start a watch on one key.
    ///
    /// The returned stream buffers events on the Rust side; the reader task
    /// runs on the current tokio runtime and never calls back into the
    /// caller.
    ///
    /// # Errors
    /// An empty key is an [`Error::InvalidArgument`] raised before anything
    /// is sent.
    pub async fn watch(&self, key: impl Into<Vec<u8>>) -> Result<EventStream, Error> {
        let key = key.into();
        self.check_usable()?;
        if key.is_empty() {
            return Err(Error::InvalidArgument(
                "the key must not be empty".to_string(),
            ));
        }
        let mut watch = self.watch_client()?;
        let stream = watch
            .watch(key, Some(etcd_client::WatchOptions::new()))
            .await?;
        Ok(EventStream::start(stream))
    }

    /// Close the client. Later operations return [`Error::ClientClosed`].
    ///
    /// The connection is closed by dropping the underlying client; calls
    /// already in flight hold clones and finish normally. Closing is
    /// idempotent.
    pub fn close(&self) {
        self.closed.store(true, Ordering::SeqCst);
        self.inner.lock().unwrap().take();
    }

    /// The checks every operation runs before touching the connection.
    fn check_usable(&self) -> Result<(), Error> {
        self.guard.check()?;
        if self.closed.load(Ordering::SeqCst) {
            return Err(Error::ClientClosed);
        }
        Ok(())
    }

    /// A cheap clone of the KV sub-client; [`Error::ClientClosed`] when the
    /// underlying client is already gone.
    fn kv_client(&self) -> Result<etcd_client::KvClient, Error> {
        let guard = self.inner.lock().unwrap();
        guard
            .as_ref()
            .map(|c| c.kv_client())
            .ok_or(Error::ClientClosed)
    }

    /// A cheap clone of the watch sub-client.
    fn watch_client(&self) -> Result<etcd_client::WatchClient, Error> {
        let guard = self.inner.lock().unwrap();
        guard
            .as_ref()
            .map(|c| c.watch_client())
            .ok_or(Error::ClientClosed)
    }
}

#[cfg(test)]
mod tests {
    use super::Client;
    use crate::error::Error;
    use crate::process::ProcessGuard;
    use std::future::Future;
    use std::sync::Mutex;
    use std::sync::atomic::AtomicBool;

    /// The error of a future that must fail; no `Debug` bounds needed.
    async fn expect_err<T>(fut: impl Future<Output = Result<T, Error>>) -> Error {
        match fut.await {
            Err(err) => err,
            Ok(_) => panic!("expected the call to fail"),
        }
    }

    /// A client built by hand for state tests: the connection stays lazy
    /// because no operation ever reaches the wire in these cases.
    fn manual_client(guard: ProcessGuard, closed: bool) -> Client {
        Client {
            inner: Mutex::new(None),
            guard,
            closed: AtomicBool::new(closed),
        }
    }

    #[tokio::test]
    async fn empty_endpoints_are_invalid_arguments() {
        let err = expect_err(Client::connect(&[])).await;
        assert!(matches!(err, Error::InvalidArgument(_)));
    }

    #[tokio::test]
    async fn unparsable_endpoint_is_invalid_argument() {
        let err = expect_err(Client::connect(&["http://a b"])).await;
        assert!(matches!(err, Error::InvalidArgument(_)));
    }

    #[tokio::test]
    async fn empty_key_is_invalid_argument_before_any_call() {
        let client = manual_client(ProcessGuard::new(), false);
        for err in [
            expect_err(client.put(b"", b"v")).await,
            expect_err(client.get(b"")).await,
            expect_err(client.watch(b"")).await,
        ] {
            assert!(matches!(err, Error::InvalidArgument(_)), "got {err:?}");
        }
    }

    #[tokio::test]
    async fn closed_client_refuses_operations() {
        let client = manual_client(ProcessGuard::new(), false);
        client.close();
        // Idempotent.
        client.close();
        let err = expect_err(client.get(b"k")).await;
        assert!(matches!(err, Error::ClientClosed), "got {err:?}");
    }

    #[tokio::test]
    async fn forked_client_refuses_operations() {
        let client = manual_client(ProcessGuard::in_other_process(), false);
        let err = expect_err(client.get(b"k")).await;
        assert!(matches!(err, Error::ForkedProcess), "got {err:?}");
    }
}
