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

use std::time::Duration;

use crate::error::Error;
use crate::kv::{CompactionOptions, DeleteOptions, GetOptions, PutOptions};
use crate::lease::{
    grant_options, time_to_live_options, validate_grant_id, validate_interval, validate_lease_id,
    validate_ttl,
};
use crate::model::{
    CompactionResponse, DeleteResponse, GetResponse, KeyValue, LeaseGrantResponse,
    LeaseKeepAliveResponse, LeaseRevokeResponse, LeaseTimeToLiveResponse, PutResponse, TxnResponse,
};
use crate::process::ProcessGuard;
use crate::stream::{
    CrateExchange, CrateSource, EventStream, KEEP_ALIVE_BUFFER_LIMIT, KeepAliveStream, confirm,
};
use crate::txn::Txn;
use crate::watch::WatchOptions;

/// The share of the granted TTL the default renewal schedule waits between
/// renewals: two spare renewals before the lease expires, as clientv3 and
/// the older Python clients do.
const KEEP_ALIVE_INTERVAL_DIVISOR: f64 = 3.0;

/// The clamp for a keep-alive interval: longer than any conceivable TTL
/// and safely below the panicking range of a duration.
const MAX_KEEP_ALIVE_INTERVAL: f64 = 100_000_000.0;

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
    /// The options carry the lease to attach, the request for the
    /// previous pair, and the flags keeping the stored value or lease.
    ///
    /// # Errors
    /// An empty key or unusable options are an [`Error::InvalidArgument`]
    /// raised before anything is sent; failures of etcd map per the error
    /// module.
    pub async fn put(
        &self,
        key: impl Into<Vec<u8>>,
        value: impl Into<Vec<u8>>,
        options: PutOptions,
    ) -> Result<PutResponse, Error> {
        let key = key.into();
        let value = value.into();
        self.check_usable()?;
        if key.is_empty() {
            return Err(Error::InvalidArgument(
                "the key must not be empty".to_string(),
            ));
        }
        options.validate(&value)?;
        let mut kv = self.kv_client()?;
        let response = kv.put(key, value, Some(options.to_crate())).await?;
        Ok(PutResponse::from(response))
    }

    /// Read one key, returning `None` when it does not exist.
    ///
    /// The options carry the revision to read as of and the serializable
    /// flag; the range selectors belong to [`Client::get_range`].
    ///
    /// # Errors
    /// An empty key or unusable options are an [`Error::InvalidArgument`]
    /// raised before anything is sent.
    pub async fn get(
        &self,
        key: impl Into<Vec<u8>>,
        options: GetOptions,
    ) -> Result<Option<KeyValue>, Error> {
        let key = key.into();
        self.check_usable()?;
        if key.is_empty() {
            return Err(Error::InvalidArgument(
                "the key must not be empty".to_string(),
            ));
        }
        if options.range_end.is_some() || options.prefix {
            return Err(Error::InvalidArgument(
                "`get` reads one key; the range selectors belong to `get_range`".to_string(),
            ));
        }
        options.validate(&key)?;
        let mut kv = self.kv_client()?;
        let response = kv.get(key, Some(options.to_crate())).await?;
        Ok(response.kvs().first().map(KeyValue::from))
    }

    /// Read a range of keys: one key, a half-open interval, or every key
    /// with a prefix — the same selectors as a watch.
    ///
    /// # Errors
    /// An empty key or unusable options are an [`Error::InvalidArgument`]
    /// raised before anything is sent; failures of etcd map per the error
    /// module.
    pub async fn get_range(
        &self,
        key: impl Into<Vec<u8>>,
        options: GetOptions,
    ) -> Result<GetResponse, Error> {
        let key = key.into();
        self.check_usable()?;
        if key.is_empty() {
            return Err(Error::InvalidArgument(
                "the key must not be empty".to_string(),
            ));
        }
        options.validate(&key)?;
        let mut kv = self.kv_client()?;
        let response = kv.get(key, Some(options.to_crate())).await?;
        Ok(GetResponse::from(response))
    }

    /// Delete one key or a range of keys — the same selectors as a read.
    ///
    /// Deleting a key that does not exist is not an error: the response
    /// reports zero deletions.
    ///
    /// # Errors
    /// An empty key or unusable options are an [`Error::InvalidArgument`]
    /// raised before anything is sent.
    pub async fn delete(
        &self,
        key: impl Into<Vec<u8>>,
        options: DeleteOptions,
    ) -> Result<DeleteResponse, Error> {
        let key = key.into();
        self.check_usable()?;
        if key.is_empty() {
            return Err(Error::InvalidArgument(
                "the key must not be empty".to_string(),
            ));
        }
        options.validate(&key)?;
        let mut kv = self.kv_client()?;
        let response = kv.delete(key, Some(options.to_crate())).await?;
        Ok(DeleteResponse::from(response))
    }

    /// Compact the event history up to the revision (inclusive); reads at
    /// earlier revisions stop working.
    ///
    /// # Errors
    /// A revision below 1 is an [`Error::InvalidArgument`] raised before
    /// anything is sent; failures of etcd map per the error module.
    pub async fn compact(
        &self,
        revision: i64,
        options: CompactionOptions,
    ) -> Result<CompactionResponse, Error> {
        self.check_usable()?;
        if revision < 1 {
            return Err(Error::InvalidArgument(
                "compaction `revision` must be a positive revision".to_string(),
            ));
        }
        let mut kv = self.kv_client()?;
        let response = kv.compact(revision, Some(options.to_crate())).await?;
        Ok(CompactionResponse::from(response))
    }

    /// Run one transaction: every comparison must hold for the `success`
    /// branch to apply, otherwise the `failure` branch applies. The branch
    /// runs atomically — all of it, or none of it: etcd rejects the whole
    /// transaction when one of its operations cannot run, and nothing is
    /// applied.
    ///
    /// # Errors
    /// A tree that does not pass [`Txn::validate`] is an
    /// [`Error::InvalidArgument`] raised before anything is sent; failures
    /// of etcd map per the error module.
    pub async fn txn(&self, txn: Txn) -> Result<TxnResponse, Error> {
        self.check_usable()?;
        txn.validate()?;
        let mut kv = self.kv_client()?;
        let response = kv.txn(txn.to_crate()).await?;
        Ok(TxnResponse::from(response))
    }

    /// Grant a lease that expires after `ttl` seconds without a renewal;
    /// `lease_id` (0 lets etcd pick one) requests a concrete identifier.
    /// The answer's TTL is what etcd chose — never below its configured
    /// minimum, so it may exceed the requested value.
    ///
    /// # Errors
    /// A TTL below 1 or a negative `lease_id` is an
    /// [`Error::InvalidArgument`] raised before anything is sent; failures
    /// of etcd map per the error module.
    pub async fn grant(&self, ttl: i64, lease_id: i64) -> Result<LeaseGrantResponse, Error> {
        self.check_usable()?;
        validate_ttl(ttl)?;
        validate_grant_id(lease_id)?;
        let mut lease = self.lease_client()?;
        let response = lease.grant(ttl, grant_options(lease_id)).await?;
        Ok(LeaseGrantResponse::from(response))
    }

    /// Revoke the lease: every key attached to it is deleted. Revoking a
    /// lease that is already gone is [`Error::LeaseExpired`].
    ///
    /// # Errors
    /// A non-positive id is an [`Error::InvalidArgument`] raised before
    /// anything is sent; failures of etcd map per the error module.
    pub async fn revoke(&self, id: i64) -> Result<LeaseRevokeResponse, Error> {
        self.check_usable()?;
        validate_lease_id(id)?;
        let mut lease = self.lease_client()?;
        let response = lease.revoke(id).await?;
        Ok(LeaseRevokeResponse::from(response))
    }

    /// Read the lease's remaining TTL in seconds, the TTL it was granted
    /// with and — with `keys` — the keys attached to it. `None` when the
    /// lease is gone (expired, revoked or never existed): etcd answers a
    /// remaining TTL of `-1` with no error, and that is `None` here, like
    /// a missing key at `get`.
    ///
    /// # Errors
    /// A non-positive id is an [`Error::InvalidArgument`] raised before
    /// anything is sent; failures of etcd map per the error module.
    pub async fn time_to_live(
        &self,
        id: i64,
        keys: bool,
    ) -> Result<Option<LeaseTimeToLiveResponse>, Error> {
        self.check_usable()?;
        validate_lease_id(id)?;
        let mut lease = self.lease_client()?;
        let response = lease.time_to_live(id, time_to_live_options(keys)).await?;
        let converted = LeaseTimeToLiveResponse::from(response);
        if converted.ttl < 0 {
            Ok(None)
        } else {
            Ok(Some(converted))
        }
    }

    /// The identifiers of every lease alive on etcd, including the ones
    /// other clients hold.
    ///
    /// # Errors
    /// Failures of etcd map per the error module.
    pub async fn leases(&self) -> Result<Vec<i64>, Error> {
        self.check_usable()?;
        let mut lease = self.lease_client()?;
        let response = lease.leases().await?;
        Ok(response.leases().iter().map(|status| status.id()).collect())
    }

    /// Renew the lease once: the remaining time is back at the granted
    /// TTL. A gone lease is [`Error::LeaseExpired`].
    ///
    /// The crate discards the answer of its own opening renewal, so the
    /// answer comes from a second one — two round trips, once.
    ///
    /// # Errors
    /// A non-positive id is an [`Error::InvalidArgument`] raised before
    /// anything is sent; failures of etcd map per the error module.
    pub async fn refresh(&self, id: i64) -> Result<LeaseKeepAliveResponse, Error> {
        let (_stream, response) = self.open_keep_alive(id, None).await?;
        Ok(response)
    }

    /// Open a renewal stream for the lease: the call returns only after
    /// etcd confirmed a renewal (a gone lease fails it with
    /// [`Error::LeaseExpired`], an unreachable etcd with
    /// [`Error::Unavailable`]). From then on a Rust task renews every
    /// `interval` seconds — by default a third of the granted TTL —
    /// without touching Python; the answers are buffered for the consumer.
    /// The lease stops being renewed when the stream is closed or dropped;
    /// a lost connection ends the stream with [`Error::Unavailable`] and
    /// the library never resumes on its own.
    ///
    /// # Errors
    /// A non-positive id or a non-positive, non-finite `interval` is an
    /// [`Error::InvalidArgument`] raised before anything is sent; failures
    /// of etcd map per the error module.
    pub async fn keep_alive(
        &self,
        id: i64,
        interval: Option<f64>,
    ) -> Result<KeepAliveStream, Error> {
        let (stream, _response) = self.open_keep_alive(id, interval).await?;
        Ok(stream)
    }

    /// The shared opening of `refresh` and `keep_alive`: validate, open
    /// the crate's exchange (its first renewal doubles as the
    /// confirmation), renew once more for the answer the crate would have
    /// discarded, and start the renewal loop. Returns the stream and that
    /// second answer — the first confirmation the caller sees.
    async fn open_keep_alive(
        &self,
        id: i64,
        interval: Option<f64>,
    ) -> Result<(KeepAliveStream, LeaseKeepAliveResponse), Error> {
        self.check_usable()?;
        validate_lease_id(id)?;
        let period = match interval {
            Some(value) => {
                validate_interval(value)?;
                Some(Duration::from_secs_f64(value.min(MAX_KEEP_ALIVE_INTERVAL)))
            }
            None => None,
        };
        let mut lease = self.lease_client()?;
        let (mut keeper, mut stream) = lease.keep_alive(id).await?;
        keeper.keep_alive().await?;
        let response = stream.message().await?.ok_or_else(|| {
            Error::Unavailable("the keep-alive stream closed without a renewal".to_string())
        })?;
        if response.ttl() <= 0 {
            return Err(Error::LeaseExpired {
                message: format!("etcd reports the lease {id} as gone"),
            });
        }
        let ttl = response.ttl();
        let period = period
            .unwrap_or_else(|| Duration::from_secs_f64(ttl as f64 / KEEP_ALIVE_INTERVAL_DIVISOR));
        let mut renewal = KeepAliveStream::new(id);
        renewal.spawn(
            CrateExchange { keeper, stream },
            period,
            KEEP_ALIVE_BUFFER_LIMIT,
        );
        Ok((renewal, LeaseKeepAliveResponse::from(response)))
    }

    /// Start a watch, confirmed by etcd.
    ///
    /// The call returns only after etcd has confirmed the watcher: a
    /// change made right after it is not missed, and the failures of the
    /// creation — etcd unreachable, the requested history already
    /// compacted, the access denied — are the errors of this call. The
    /// returned stream buffers events on the Rust side; the reader task
    /// runs on the current tokio runtime and never calls back into the
    /// caller. When the connection breaks, the stream ends with
    /// [`Error::WatchInterrupted`] carrying the revision to resume from;
    /// the library never reconnects on its own.
    ///
    /// # Errors
    /// An empty key or unusable options are an [`Error::InvalidArgument`]
    /// raised before anything is sent; failures of etcd map per the error
    /// module.
    pub async fn watch(
        &self,
        key: impl Into<Vec<u8>>,
        options: WatchOptions,
    ) -> Result<EventStream, Error> {
        let key = key.into();
        self.check_usable()?;
        if key.is_empty() {
            return Err(Error::InvalidArgument(
                "the key must not be empty".to_string(),
            ));
        }
        options.validate(&key)?;
        let mut watch = self.watch_client()?;
        let crate_options = options.to_crate();
        let crate_stream = watch.watch(key, Some(crate_options)).await?;
        let confirmed = confirm(CrateSource(crate_stream), options.start_revision).await?;
        let mut stream = EventStream::new(confirmed.base);
        stream.prime(confirmed.events).await;
        stream.spawn(confirmed.stream);
        Ok(stream)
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

    /// A cheap clone of the lease sub-client.
    fn lease_client(&self) -> Result<etcd_client::LeaseClient, Error> {
        let guard = self.inner.lock().unwrap();
        guard
            .as_ref()
            .map(|c| c.lease_client())
            .ok_or(Error::ClientClosed)
    }
}

#[cfg(test)]
mod tests {
    use super::Client;
    use crate::error::Error;
    use crate::kv::{CompactionOptions, DeleteOptions, GetOptions, PutOptions};
    use crate::process::ProcessGuard;
    use crate::txn::{Txn, TxnOp};
    use crate::watch::WatchOptions;
    use std::future::Future;
    use std::sync::Mutex;
    use std::sync::atomic::AtomicBool;

    /// A transaction that passes every local check; the (absent)
    /// connection is what a manual client fails on next.
    fn usable_txn() -> Txn {
        Txn {
            success: vec![
                TxnOp::put(b"txn/key", b"v", PutOptions::default()).expect("a usable put"),
            ],
            ..Txn::default()
        }
    }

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
            expect_err(client.put(b"", b"v", PutOptions::default())).await,
            expect_err(client.get(b"", GetOptions::default())).await,
            expect_err(client.get_range(b"", GetOptions::default())).await,
            expect_err(client.delete(b"", DeleteOptions::default())).await,
            expect_err(client.watch(b"", WatchOptions::default())).await,
        ] {
            assert!(matches!(err, Error::InvalidArgument(_)), "got {err:?}");
        }
    }

    #[tokio::test]
    async fn unusable_watch_options_are_invalid_arguments() {
        let client = manual_client(ProcessGuard::new(), false);
        // Built by hand, so the checks run before anything touches the
        // (absent) connection: the connection is not needed to reject them.
        let cases = [
            WatchOptions {
                prefix: true,
                range_end: Some(b"zz".to_vec()),
                ..WatchOptions::default()
            },
            WatchOptions {
                range_end: Some(b"key".to_vec()),
                ..WatchOptions::default()
            },
            WatchOptions {
                start_revision: Some(0),
                ..WatchOptions::default()
            },
        ];
        for options in cases {
            let err = expect_err(client.watch(b"key", options)).await;
            assert!(matches!(err, Error::InvalidArgument(_)), "got {err:?}");
        }
    }

    #[tokio::test]
    async fn unusable_put_options_are_invalid_arguments() {
        let client = manual_client(ProcessGuard::new(), false);
        for options in [
            PutOptions {
                lease: -1,
                ..Default::default()
            },
            PutOptions {
                ignore_value: true,
                ..Default::default()
            },
            PutOptions {
                ignore_lease: true,
                lease: 5,
                ..Default::default()
            },
        ] {
            let err = expect_err(client.put(b"key", b"v", options)).await;
            assert!(matches!(err, Error::InvalidArgument(_)), "got {err:?}");
        }
        // An empty value goes with ignore_value; the (absent) connection
        // would be the next thing to fail, not the argument check.
        let err = expect_err(client.put(
            b"key",
            b"",
            PutOptions {
                ignore_value: true,
                ..Default::default()
            },
        ))
        .await;
        assert!(!matches!(err, Error::InvalidArgument(_)), "got {err:?}");
    }

    #[tokio::test]
    async fn get_rejects_range_selectors() {
        let client = manual_client(ProcessGuard::new(), false);
        for options in [
            GetOptions {
                range_end: Some(b"kez".to_vec()),
                ..Default::default()
            },
            GetOptions {
                prefix: true,
                ..Default::default()
            },
        ] {
            let err = expect_err(client.get(b"key", options)).await;
            assert!(matches!(err, Error::InvalidArgument(_)), "got {err:?}");
        }
    }

    #[tokio::test]
    async fn unusable_read_options_are_invalid_arguments() {
        let client = manual_client(ProcessGuard::new(), false);
        let cases = [
            GetOptions {
                revision: Some(0),
                ..Default::default()
            },
            GetOptions {
                limit: Some(-1),
                ..Default::default()
            },
            GetOptions {
                min_mod_revision: Some(-1),
                ..Default::default()
            },
            GetOptions {
                max_create_revision: Some(-1),
                ..Default::default()
            },
            // An empty range: the end does not exceed the key.
            GetOptions {
                range_end: Some(b"key".to_vec()),
                ..Default::default()
            },
        ];
        for options in cases {
            let err = expect_err(client.get_range(b"key", options.clone())).await;
            assert!(
                matches!(err, Error::InvalidArgument(_)),
                "get_range: {err:?}"
            );
            let err = expect_err(client.get(b"key", options)).await;
            assert!(matches!(err, Error::InvalidArgument(_)), "get: {err:?}");
        }
    }

    #[tokio::test]
    async fn unusable_delete_options_are_invalid_arguments() {
        let client = manual_client(ProcessGuard::new(), false);
        for options in [
            DeleteOptions {
                prefix: true,
                range_end: Some(b"kez".to_vec()),
                ..Default::default()
            },
            DeleteOptions {
                range_end: Some(b"k".to_vec()),
                ..Default::default()
            },
        ] {
            let err = expect_err(client.delete(b"key", options)).await;
            assert!(matches!(err, Error::InvalidArgument(_)), "got {err:?}");
        }
    }

    #[tokio::test]
    async fn unusable_compaction_revision_is_invalid_argument() {
        let client = manual_client(ProcessGuard::new(), false);
        for revision in [0, -1] {
            let err = expect_err(client.compact(revision, CompactionOptions::default())).await;
            assert!(matches!(err, Error::InvalidArgument(_)), "got {err:?}");
        }
    }

    #[tokio::test]
    async fn unusable_lease_arguments_are_invalid_arguments() {
        let client = manual_client(ProcessGuard::new(), false);
        for err in [
            expect_err(client.grant(0, 0)).await,
            expect_err(client.grant(-5, 0)).await,
            expect_err(client.grant(60, -1)).await,
            expect_err(client.revoke(0)).await,
            expect_err(client.revoke(-7)).await,
            expect_err(client.time_to_live(0, false)).await,
            expect_err(client.time_to_live(-1, true)).await,
            expect_err(client.refresh(0)).await,
            expect_err(client.refresh(-1)).await,
            expect_err(client.keep_alive(0, None)).await,
            expect_err(client.keep_alive(-1, None)).await,
            expect_err(client.keep_alive(1, Some(0.0))).await,
            expect_err(client.keep_alive(1, Some(-0.5))).await,
            expect_err(client.keep_alive(1, Some(f64::NAN))).await,
            expect_err(client.keep_alive(1, Some(f64::INFINITY))).await,
        ] {
            assert!(matches!(err, Error::InvalidArgument(_)), "got {err:?}");
        }
    }

    #[tokio::test]
    async fn usable_lease_arguments_reach_the_connection_check() {
        // Valid arguments pass validation and land on the (absent)
        // connection: the refusal is the client state, not the argument.
        let client = manual_client(ProcessGuard::new(), false);
        for err in [
            expect_err(client.grant(60, 0)).await,
            expect_err(client.revoke(1)).await,
            expect_err(client.time_to_live(1, true)).await,
            expect_err(client.leases()).await,
            expect_err(client.refresh(1)).await,
            expect_err(client.keep_alive(1, Some(0.2))).await,
        ] {
            assert!(matches!(err, Error::ClientClosed), "got {err:?}");
        }
    }

    #[tokio::test]
    async fn an_invalid_txn_is_rejected_before_the_connection() {
        let client = manual_client(ProcessGuard::new(), false);
        // Hand-built over the public fields, bypassing the constructors:
        // the empty key and the excess nesting must be caught before the
        // (absent) connection is touched.
        let empty_key = Txn {
            success: vec![TxnOp::Put {
                key: Vec::new(),
                value: b"v".to_vec(),
                options: PutOptions::default(),
            }],
            ..Txn::default()
        };
        let err = expect_err(client.txn(empty_key)).await;
        assert!(matches!(err, Error::InvalidArgument(_)), "got {err:?}");

        let mut deep = Txn {
            success: vec![
                TxnOp::put(b"txn/key", b"v", PutOptions::default()).expect("a usable put"),
            ],
            ..Txn::default()
        };
        for _ in 0..33 {
            deep = Txn {
                failure: vec![TxnOp::Txn(deep)],
                ..Txn::default()
            };
        }
        let err = expect_err(client.txn(deep)).await;
        assert!(matches!(err, Error::InvalidArgument(_)), "got {err:?}");
    }

    #[tokio::test]
    async fn a_forked_client_refuses_watch_too() {
        let client = manual_client(ProcessGuard::in_other_process(), false);
        let err = expect_err(client.watch(b"key", WatchOptions::default())).await;
        assert!(matches!(err, Error::ForkedProcess), "got {err:?}");
    }

    #[tokio::test]
    async fn forked_client_refuses_operations() {
        let client = manual_client(ProcessGuard::in_other_process(), false);
        for err in [
            expect_err(client.get(b"k", GetOptions::default())).await,
            expect_err(client.get_range(b"k", GetOptions::default())).await,
            expect_err(client.delete(b"k", DeleteOptions::default())).await,
            expect_err(client.compact(1, CompactionOptions::default())).await,
            expect_err(client.txn(usable_txn())).await,
            expect_err(client.grant(60, 0)).await,
            expect_err(client.revoke(1)).await,
            expect_err(client.time_to_live(1, false)).await,
            expect_err(client.leases()).await,
            expect_err(client.refresh(1)).await,
            expect_err(client.keep_alive(1, None)).await,
        ] {
            assert!(matches!(err, Error::ForkedProcess), "got {err:?}");
        }
    }

    #[tokio::test]
    async fn closed_client_refuses_operations() {
        let client = manual_client(ProcessGuard::new(), false);
        client.close();
        // Idempotent.
        client.close();
        for err in [
            expect_err(client.put(b"k", b"v", PutOptions::default())).await,
            expect_err(client.get(b"k", GetOptions::default())).await,
            expect_err(client.get_range(b"k", GetOptions::default())).await,
            expect_err(client.delete(b"k", DeleteOptions::default())).await,
            expect_err(client.compact(1, CompactionOptions::default())).await,
            expect_err(client.txn(usable_txn())).await,
            expect_err(client.grant(60, 0)).await,
            expect_err(client.revoke(1)).await,
            expect_err(client.time_to_live(1, false)).await,
            expect_err(client.leases()).await,
            expect_err(client.refresh(1)).await,
            expect_err(client.keep_alive(1, None)).await,
        ] {
            assert!(matches!(err, Error::ClientClosed), "got {err:?}");
        }
    }
}
