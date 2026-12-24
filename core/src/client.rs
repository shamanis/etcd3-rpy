//! The client of the core: connects to etcd, performs KV operations and
//! starts watch streams.
//!
//! The connection is lazy when the client has no credentials: `connect`
//! only validates and parses, and the first operation reports a dead etcd
//! as [`Error::Unavailable`]. With credentials `connect` authenticates
//! right away — the single `Authenticate` RPC is the price of an unusable
//! password being visible at start. Methods take `&self` and clone the
//! cheap underlying sub-client per call, so one client object serves
//! concurrent tasks and threads; the keep-alive tasks hold the shared
//! state to re-authenticate and reopen their exchange when the token
//! stops being accepted. Closing drops the underlying client; operations
//! in flight finish on their clones.

use std::collections::HashMap;
use std::future::Future;
use std::pin::Pin;
use std::sync::Arc;
use std::sync::Mutex;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};

use etcd_client;
use etcd_client::AlarmAction;
use etcd_client::AlarmOptions;
use etcd_client::AlarmType;
use etcd_client::Client as CrateClient;
use etcd_client::MemberAddOptions;

use std::time::Duration;

use crate::auth::{Credentials, build_permission, revoke_options, validate_name};
use crate::error::{Error, is_stale_token};
use crate::kv::{CompactionOptions, DeleteOptions, GetOptions, PutOptions};
use crate::lease::{
    grant_options, time_to_live_options, validate_grant_id, validate_interval, validate_lease_id,
    validate_ttl,
};
use crate::model::{
    Alarm, AuthResponse, CompactionResponse, DeleteResponse, GetResponse, HashKVResponse, KeyValue,
    LeaseGrantResponse, LeaseKeepAliveResponse, LeaseRevokeResponse, LeaseTimeToLiveResponse,
    Member, PutResponse, RoleGetResponse, Status, TxnResponse, UserGetResponse,
};
use crate::process::ProcessGuard;
use crate::range::validate_range;
use crate::stream::{
    CrateExchange, CrateSource, EventStream, KEEP_ALIVE_BUFFER_LIMIT, KeepAliveStream, LeaseOpener,
    confirm,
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

/// The parts of a client the operations and the keep-alive tasks share:
/// the connection slot, the credentials, and the serialized token refresh.
/// The keep-alive loop holds a clone of this state to re-authenticate and
/// reopen its exchange without a client handle.
pub(crate) struct ClientState {
    inner: Mutex<Option<CrateClient>>,
    credentials: Option<Credentials>,
    /// Serializes re-authentication: concurrent stale-token failures
    /// refresh once.
    refresh_lock: tokio::sync::Mutex<()>,
    /// Bumped after every successful refresh; a waiter whose call began
    /// before a refresh skips its own — the token is already fresh.
    refresh_generation: AtomicU64,
    /// The addresses the connection was built from, as the caller passed
    /// them: per-member operations spell `endpoint` exactly this way.
    endpoints: Vec<String>,
    /// The connect options of the connection: a client pinned to one
    /// endpoint connects with the same credentials and TLS.
    connect_options: Option<etcd_client::ConnectOptions>,
    /// Crate clients pinned to a single endpoint each, created lazily on
    /// the first operation addressed there. A short lock: the connect
    /// await happens outside it, and a rare race keeps one client via
    /// `or_insert` and drops the other — dropping closes a channel.
    pinned: Mutex<HashMap<String, CrateClient>>,
}

impl ClientState {
    /// A cheap clone of the shared client; [`Error::ClientClosed`] when
    /// the underlying client is already gone.
    pub(crate) fn shared_client(&self) -> Result<CrateClient, Error> {
        let guard = self.inner.lock().unwrap();
        guard.as_ref().map(Clone::clone).ok_or(Error::ClientClosed)
    }

    /// The crate client an operation goes through: the shared one without
    /// an endpoint, the shared one when the connection has a single
    /// address equal to `endpoint`, or a client pinned to that address.
    /// An address outside the `connect` list is an
    /// [`Error::InvalidArgument`] before any network touch.
    pub(crate) async fn client_for(&self, endpoint: Option<&str>) -> Result<CrateClient, Error> {
        let Some(endpoint) = endpoint else {
            return self.shared_client();
        };
        // A single-address connection is that address; the check reads
        // the slot under the lock and `shared_client` takes it again, so
        // the guard must go first — the mutex is not reentrant.
        let spelled_alone = {
            let guard = self.inner.lock().unwrap();
            guard.is_some() && self.endpoints.len() == 1 && self.endpoints[0] == endpoint
        };
        if spelled_alone {
            return self.shared_client();
        }
        if !self.endpoints.iter().any(|known| known == endpoint) {
            return Err(Error::InvalidArgument(format!(
                "`endpoint` must be one of the addresses passed to `connect`: {endpoint:?} is not"
            )));
        }
        if let Some(client) = self.pinned.lock().unwrap().get(endpoint) {
            return Ok(client.clone());
        }
        // The crate's connect only builds the channel and is lazy: the
        // wire is touched by the operation itself. Each pinned client
        // carries the credentials and refreshes its own token.
        let client =
            CrateClient::connect(vec![endpoint.to_string()], self.connect_options.clone()).await?;
        let mut pinned = self.pinned.lock().unwrap();
        Ok(pinned.entry(endpoint.to_string()).or_insert(client).clone())
    }
    /// A cheap clone of the KV sub-client; [`Error::ClientClosed`] when
    /// the underlying client is already gone.
    pub(crate) fn kv_client(&self) -> Result<etcd_client::KvClient, Error> {
        let guard = self.inner.lock().unwrap();
        guard
            .as_ref()
            .map(|c| c.kv_client())
            .ok_or(Error::ClientClosed)
    }

    /// A cheap clone of the watch sub-client.
    pub(crate) fn watch_client(&self) -> Result<etcd_client::WatchClient, Error> {
        let guard = self.inner.lock().unwrap();
        guard
            .as_ref()
            .map(|c| c.watch_client())
            .ok_or(Error::ClientClosed)
    }

    /// A cheap clone of the lease sub-client.
    pub(crate) fn lease_client(&self) -> Result<etcd_client::LeaseClient, Error> {
        let guard = self.inner.lock().unwrap();
        guard
            .as_ref()
            .map(|c| c.lease_client())
            .ok_or(Error::ClientClosed)
    }

    /// A cheap clone of the auth sub-client.
    pub(crate) fn auth_client(&self) -> Result<etcd_client::AuthClient, Error> {
        let guard = self.inner.lock().unwrap();
        guard
            .as_ref()
            .map(|c| c.auth_client())
            .ok_or(Error::ClientClosed)
    }

    /// A cheap clone of the cluster sub-client.
    pub(crate) fn cluster_client(&self) -> Result<etcd_client::ClusterClient, Error> {
        let guard = self.inner.lock().unwrap();
        guard
            .as_ref()
            .map(|c| c.cluster_client())
            .ok_or(Error::ClientClosed)
    }

    /// A cheap clone of the maintenance sub-client of the shared client.
    pub(crate) fn maintenance_client(&self) -> Result<etcd_client::MaintenanceClient, Error> {
        Ok(self.shared_client()?.maintenance_client())
    }

    /// The client of the state has a slot and credentials on file — the
    /// two things a stale-token recovery needs.
    pub(crate) fn recoverable(&self) -> bool {
        self.credentials.is_some() && self.inner.lock().unwrap().is_some()
    }

    /// Re-authenticate with the stored credentials. Concurrent callers
    /// serialize; one whose call started before an already-finished
    /// refresh skips its own — the token is fresh enough for its retry.
    ///
    /// # Errors
    /// [`Error::ClientClosed`] without a connection; the failure of the
    /// `Authenticate` call otherwise (a changed password is
    /// [`Error::AuthFailed`]).
    pub(crate) async fn refresh_token(&self) -> Result<(), Error> {
        let generation_before = self.refresh_generation.load(Ordering::SeqCst);
        let _permit = self.refresh_lock.lock().await;
        if self.refresh_generation.load(Ordering::SeqCst) != generation_before {
            return Ok(());
        }
        let client = {
            let guard = self.inner.lock().unwrap();
            guard
                .as_ref()
                .map(Clone::clone)
                .ok_or(Error::ClientClosed)?
        };
        client.refresh_token().await.map_err(Error::from)?;
        self.refresh_generation.fetch_add(1, Ordering::SeqCst);
        Ok(())
    }

    /// Run `call`, and on a stale-token failure — the token expired, was
    /// lost in a restart or an auth toggle, or went stale in the JWT mode
    /// — re-authenticate with the stored credentials and run it once more.
    /// The result of the retry is the caller's answer; a second stale
    /// token is not retried.
    // The explicit `'a` ties the boxed futures of both `call()` invocations
    // to the borrow of `self`; clippy's elision lint does not see the second
    // use through the `impl Fn` argument.
    #[allow(clippy::needless_lifetimes)]
    pub(crate) async fn with_token_retry<'a, T>(
        &'a self,
        call: impl Fn() -> Pin<Box<dyn Future<Output = Result<T, Error>> + Send + 'a>>,
    ) -> Result<T, Error> {
        match call().await {
            Err(err) if is_stale_token(&err) && self.recoverable() => {
                self.refresh_token().await?;
                call().await
            }
            outcome => outcome,
        }
    }
}

/// A connection to etcd.
pub struct Client {
    state: Arc<ClientState>,
    guard: ProcessGuard,
    closed: AtomicBool,
}

impl Client {
    /// Open a connection to one or more etcd endpoints.
    ///
    /// Without credentials nothing happens here: the endpoints are
    /// validated and parsed, and the actual connection is established by
    /// the first operation. When etcd is unreachable at that moment the
    /// operation returns [`Error::Unavailable`]; the same client keeps
    /// working once etcd is back, without reconnecting by hand.
    ///
    /// With credentials the single `Authenticate` RPC runs inside
    /// `connect`: rejected credentials are [`Error::AuthFailed`] there,
    /// an unreachable etcd [`Error::Unavailable`].
    ///
    /// The TLS options come from [`crate::tls::prepare`], which checked
    /// the endpoint scheme rule and read the files — `Some` exactly when
    /// the endpoint list is `https://`-only, so a failed TLS handshake
    /// surfaces as [`Error::Unavailable`] from the first operation, or
    /// from `connect` itself with credentials. A direct caller that skips
    /// `prepare` still gets working TLS: an `https://` list falls back to
    /// the system trust store instead of the crate's empty default, which
    /// would trust no certificate at all.
    ///
    /// # Errors
    /// An empty endpoint list or an unparsable address is an
    /// [`Error::InvalidArgument`]; the authentication failure of the
    /// eager connect maps per the error module.
    pub async fn connect(
        endpoints: &[&str],
        credentials: Option<Credentials>,
        tls: Option<etcd_client::TlsOptions>,
    ) -> Result<Self, Error> {
        if endpoints.is_empty() {
            return Err(Error::InvalidArgument(
                "at least one endpoint address is required".to_string(),
            ));
        }
        let mut options = credentials.as_ref().map(|c| {
            etcd_client::ConnectOptions::new()
                .with_user(c.user.clone(), c.password.clone())
                .with_auto_token_refresh(true)
        });
        if let Some(tls_options) = tls {
            options = Some(match options {
                Some(built) => built.with_tls(tls_options),
                None => etcd_client::ConnectOptions::new().with_tls(tls_options),
            });
        } else if endpoints
            .iter()
            .any(|endpoint| endpoint.starts_with("https://"))
        {
            let tls_options = crate::tls::TlsArguments::default().build_options()?;
            options = Some(etcd_client::ConnectOptions::new().with_tls(tls_options));
        }
        let inner = CrateClient::connect(endpoints.to_vec(), options.clone()).await?;
        Ok(Self {
            state: Arc::new(ClientState {
                inner: Mutex::new(Some(inner)),
                credentials,
                refresh_lock: tokio::sync::Mutex::new(()),
                refresh_generation: AtomicU64::new(0),
                endpoints: endpoints
                    .iter()
                    .map(|endpoint| endpoint.to_string())
                    .collect(),
                connect_options: options,
                pinned: Mutex::new(HashMap::new()),
            }),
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
        let response = self
            .state
            .with_token_retry(|| {
                Box::pin(async {
                    let mut kv = self.state.kv_client()?;
                    kv.put(key.clone(), value.clone(), Some(options.to_crate()))
                        .await
                        .map_err(Error::from)
                })
            })
            .await?;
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
        let response = self
            .state
            .with_token_retry(|| {
                Box::pin(async {
                    let mut kv = self.state.kv_client()?;
                    kv.get(key.clone(), Some(options.to_crate()))
                        .await
                        .map_err(Error::from)
                })
            })
            .await?;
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
        let response = self
            .state
            .with_token_retry(|| {
                Box::pin(async {
                    let mut kv = self.state.kv_client()?;
                    kv.get(key.clone(), Some(options.to_crate()))
                        .await
                        .map_err(Error::from)
                })
            })
            .await?;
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
        let response = self
            .state
            .with_token_retry(|| {
                Box::pin(async {
                    let mut kv = self.state.kv_client()?;
                    kv.delete(key.clone(), Some(options.to_crate()))
                        .await
                        .map_err(Error::from)
                })
            })
            .await?;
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
        let response = self
            .state
            .with_token_retry(|| {
                Box::pin(async {
                    let mut kv = self.state.kv_client()?;
                    kv.compact(revision, Some(options.to_crate()))
                        .await
                        .map_err(Error::from)
                })
            })
            .await?;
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
        let response = self
            .state
            .with_token_retry(|| {
                Box::pin(async {
                    let mut kv = self.state.kv_client()?;
                    kv.txn(txn.to_crate()).await.map_err(Error::from)
                })
            })
            .await?;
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
        let response = self
            .state
            .with_token_retry(|| {
                Box::pin(async {
                    let mut lease = self.state.lease_client()?;
                    lease
                        .grant(ttl, grant_options(lease_id))
                        .await
                        .map_err(Error::from)
                })
            })
            .await?;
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
        let response = self
            .state
            .with_token_retry(|| {
                Box::pin(async {
                    let mut lease = self.state.lease_client()?;
                    lease.revoke(id).await.map_err(Error::from)
                })
            })
            .await?;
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
        let response = self
            .state
            .with_token_retry(|| {
                Box::pin(async {
                    let mut lease = self.state.lease_client()?;
                    lease
                        .time_to_live(id, time_to_live_options(keys))
                        .await
                        .map_err(Error::from)
                })
            })
            .await?;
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
        let response = self
            .state
            .with_token_retry(|| {
                Box::pin(async {
                    let mut lease = self.state.lease_client()?;
                    lease.leases().await.map_err(Error::from)
                })
            })
            .await?;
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
    /// When etcd stops accepting the token mid-stream, the task
    /// re-authenticates and reopens the exchange itself; the stream ends
    /// with [`Error::AuthFailed`] only when the credentials are no longer
    /// valid, the right to renew is gone or the client is closed. A lost
    /// connection ends the stream with [`Error::Unavailable`] and the
    /// library never resumes on its own.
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
    /// the crate's exchange under the stale-token retry (its first renewal
    /// doubles as the confirmation), renew once more for the answer the
    /// crate would have discarded, and start the renewal loop over a
    /// reopener bound to the shared state. Returns the stream and that
    /// second answer — the first confirmation the caller sees.
    async fn open_keep_alive(
        &self,
        id: i64,
        interval: Option<f64>,
    ) -> Result<(KeepAliveStream, LeaseKeepAliveResponse), Error> {
        self.check_usable()?;
        validate_lease_id(id)?;
        let fixed_period = match interval {
            Some(value) => {
                validate_interval(value)?;
                Some(Duration::from_secs_f64(value.min(MAX_KEEP_ALIVE_INTERVAL)))
            }
            None => None,
        };
        let (exchange, answer) = self
            .state
            .with_token_retry(|| {
                Box::pin(async { open_keep_alive_exchange(&self.state, id).await })
            })
            .await?;
        let period = fixed_period.unwrap_or_else(|| {
            Duration::from_secs_f64(answer.ttl as f64 / KEEP_ALIVE_INTERVAL_DIVISOR)
        });
        let mut renewal = KeepAliveStream::new(id);
        renewal.spawn_reopenable(
            exchange,
            Some(Arc::new(LeaseOpener {
                state: Arc::clone(&self.state),
                id,
            })),
            period,
            KEEP_ALIVE_BUFFER_LIMIT,
        );
        Ok((renewal, answer))
    }

    /// Start a watch, confirmed by etcd.
    ///
    /// The call returns only after etcd has confirmed the watcher: a
    /// change made right after it is not missed, and the failures of the
    /// creation — etcd unreachable, the requested history already
    /// compacted, the access denied, the token stale — are the errors of
    /// this call. A stale-token refusal is retried once after a
    /// re-authentication. The returned stream buffers events on the Rust
    /// side; the reader task runs on the current tokio runtime and never
    /// calls back into the caller. When the connection breaks, the stream
    /// ends with [`Error::WatchInterrupted`] carrying the revision to
    /// resume from; the library never reconnects on its own.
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
        let start_revision = options.start_revision;
        let confirmed = self
            .state
            .with_token_retry(|| {
                Box::pin(async {
                    let mut watch = self.state.watch_client()?;
                    // Creating the gRPC stream is bounded by the same
                    // confirmation deadline: a dial into a silent peer must
                    // not hang past it either.
                    let crate_stream = tokio::time::timeout(
                        crate::stream::CONFIRM_TIMEOUT,
                        watch.watch(key.clone(), Some(options.to_crate())),
                    )
                    .await
                    .map_err(|_| {
                        Error::Unavailable(
                            "the watch stream was not created within 30s".to_string(),
                        )
                    })??;
                    confirm(CrateSource(crate_stream), start_revision).await
                })
            })
            .await?;
        let mut stream = EventStream::new(confirmed.base);
        stream.prime(confirmed.events).await;
        stream.spawn(confirmed.stream);
        Ok(stream)
    }

    // --- The Auth service: enabling and disabling authentication, users,
    // --- roles, permissions. Every method validates before sending and
    // --- runs under the stale-token retry; refusals of etcd — a missing
    // --- user, a duplicate role, the root protections — map per the
    // --- error module (`RequestRejected`, not `AuthFailed`).

    /// Enable authentication cluster-wide; `root` with the implicit `root`
    /// role must exist. Repeated calls are not errors.
    pub async fn auth_enable(&self) -> Result<AuthResponse, Error> {
        self.check_usable()?;
        let response = self
            .state
            .with_token_retry(|| {
                Box::pin(async {
                    let mut auth = self.state.auth_client()?;
                    auth.auth_enable().await.map_err(Error::from)
                })
            })
            .await?;
        Ok(AuthResponse::from(response))
    }

    /// Disable authentication cluster-wide. Repeated calls are not errors.
    pub async fn auth_disable(&self) -> Result<AuthResponse, Error> {
        self.check_usable()?;
        let response = self
            .state
            .with_token_retry(|| {
                Box::pin(async {
                    let mut auth = self.state.auth_client()?;
                    auth.auth_disable().await.map_err(Error::from)
                })
            })
            .await?;
        Ok(AuthResponse::from(response))
    }

    /// Create a user with a password, or — with `password: None` — a user
    /// that can only log in with a client certificate whose CN is the name.
    /// A duplicate name is [`Error::RequestRejected`] with
    /// `FAILED_PRECONDITION`.
    pub async fn auth_user_add(
        &self,
        name: &str,
        password: Option<&str>,
    ) -> Result<AuthResponse, Error> {
        self.check_usable()?;
        validate_name(name, "user")?;
        let password = password.map(str::to_string);
        let response = self
            .state
            .with_token_retry(|| {
                let name = name.to_string();
                let password = password.clone();
                Box::pin(async move {
                    let mut auth = self.state.auth_client()?;
                    let options = password
                        .is_none()
                        .then(etcd_client::UserAddOptions::new)
                        .map(etcd_client::UserAddOptions::with_no_pwd);
                    let password = password.unwrap_or_default();
                    auth.user_add(name, password, options)
                        .await
                        .map_err(Error::from)
                })
            })
            .await?;
        Ok(AuthResponse::from(response))
    }

    /// Read a user's roles. A user may read their own entry without the
    /// `root` role; reading another name is [`Error::AuthFailed`] with
    /// `PERMISSION_DENIED`.
    pub async fn auth_user_get(&self, name: &str) -> Result<UserGetResponse, Error> {
        self.check_usable()?;
        validate_name(name, "user")?;
        let response = self
            .state
            .with_token_retry(|| {
                Box::pin(async {
                    let mut auth = self.state.auth_client()?;
                    auth.user_get(name.to_string()).await.map_err(Error::from)
                })
            })
            .await?;
        Ok(UserGetResponse::from(response))
    }

    /// The names of every user; requires the `root` role.
    pub async fn auth_user_list(&self) -> Result<Vec<String>, Error> {
        self.check_usable()?;
        let response = self
            .state
            .with_token_retry(|| {
                Box::pin(async {
                    let mut auth = self.state.auth_client()?;
                    auth.user_list().await.map_err(Error::from)
                })
            })
            .await?;
        Ok(response.users().to_vec())
    }

    /// Delete a user. A missing name is [`Error::RequestRejected`] with
    /// `FAILED_PRECONDITION`; deleting `root` while auth is enabled is
    /// rejected by etcd's own protection.
    pub async fn auth_user_delete(&self, name: &str) -> Result<AuthResponse, Error> {
        self.check_usable()?;
        validate_name(name, "user")?;
        let response = self
            .state
            .with_token_retry(|| {
                Box::pin(async {
                    let mut auth = self.state.auth_client()?;
                    auth.user_delete(name.to_string())
                        .await
                        .map_err(Error::from)
                })
            })
            .await?;
        Ok(AuthResponse::from(response))
    }

    /// Change a user's password; the user's outstanding tokens stop
    /// working.
    pub async fn auth_user_change_password(
        &self,
        name: &str,
        password: &str,
    ) -> Result<AuthResponse, Error> {
        self.check_usable()?;
        validate_name(name, "user")?;
        let response = self
            .state
            .with_token_retry(|| {
                Box::pin(async {
                    let mut auth = self.state.auth_client()?;
                    auth.user_change_password(name.to_string(), password.to_string())
                        .await
                        .map_err(Error::from)
                })
            })
            .await?;
        Ok(AuthResponse::from(response))
    }

    /// Grant a role to a user; granting an already held role is not an
    /// error.
    pub async fn auth_user_grant_role(
        &self,
        name: &str,
        role: &str,
    ) -> Result<AuthResponse, Error> {
        self.check_usable()?;
        validate_name(name, "user")?;
        validate_name(role, "role")?;
        let response = self
            .state
            .with_token_retry(|| {
                Box::pin(async {
                    let mut auth = self.state.auth_client()?;
                    auth.user_grant_role(name.to_string(), role.to_string())
                        .await
                        .map_err(Error::from)
                })
            })
            .await?;
        Ok(AuthResponse::from(response))
    }

    /// Revoke a role from a user; a role the user does not hold is
    /// [`Error::RequestRejected`] with `FAILED_PRECONDITION`.
    pub async fn auth_user_revoke_role(
        &self,
        name: &str,
        role: &str,
    ) -> Result<AuthResponse, Error> {
        self.check_usable()?;
        validate_name(name, "user")?;
        validate_name(role, "role")?;
        let response = self
            .state
            .with_token_retry(|| {
                Box::pin(async {
                    let mut auth = self.state.auth_client()?;
                    auth.user_revoke_role(name.to_string(), role.to_string())
                        .await
                        .map_err(Error::from)
                })
            })
            .await?;
        Ok(AuthResponse::from(response))
    }

    /// Create a role with no permissions. A duplicate name is
    /// [`Error::RequestRejected`] with `FAILED_PRECONDITION`.
    pub async fn auth_role_add(&self, name: &str) -> Result<AuthResponse, Error> {
        self.check_usable()?;
        validate_name(name, "role")?;
        let response = self
            .state
            .with_token_retry(|| {
                Box::pin(async {
                    let mut auth = self.state.auth_client()?;
                    auth.role_add(name.to_string()).await.map_err(Error::from)
                })
            })
            .await?;
        Ok(AuthResponse::from(response))
    }

    /// Read a role's stored permissions. A user may read a role they hold
    /// without the `root` role.
    pub async fn auth_role_get(&self, name: &str) -> Result<RoleGetResponse, Error> {
        self.check_usable()?;
        validate_name(name, "role")?;
        let response = self
            .state
            .with_token_retry(|| {
                Box::pin(async {
                    let mut auth = self.state.auth_client()?;
                    auth.role_get(name.to_string()).await.map_err(Error::from)
                })
            })
            .await?;
        Ok(RoleGetResponse::from(response))
    }

    /// The names of every role; requires the `root` role.
    pub async fn auth_role_list(&self) -> Result<Vec<String>, Error> {
        self.check_usable()?;
        let response = self
            .state
            .with_token_retry(|| {
                Box::pin(async {
                    let mut auth = self.state.auth_client()?;
                    auth.role_list().await.map_err(Error::from)
                })
            })
            .await?;
        Ok(response.roles().to_vec())
    }

    /// Delete a role — it disappears from every user holding it, and the
    /// permissions are gone immediately.
    pub async fn auth_role_delete(&self, name: &str) -> Result<AuthResponse, Error> {
        self.check_usable()?;
        validate_name(name, "role")?;
        let response = self
            .state
            .with_token_retry(|| {
                Box::pin(async {
                    let mut auth = self.state.auth_client()?;
                    auth.role_delete(name.to_string())
                        .await
                        .map_err(Error::from)
                })
            })
            .await?;
        Ok(AuthResponse::from(response))
    }

    /// Grant a role a permission of `perm_type` (`READ`, `WRITE` or
    /// `READWRITE`) on one key, a half-open range, a prefix or every key
    /// from the key — the same selectors as a read. Granting over the same
    /// key and range end replaces the type.
    pub async fn auth_role_grant_permission(
        &self,
        name: &str,
        key: &[u8],
        perm_type: &str,
        range_end: Option<&[u8]>,
        prefix: bool,
    ) -> Result<AuthResponse, Error> {
        self.check_usable()?;
        validate_name(name, "role")?;
        let permission = build_permission(key, perm_type, range_end, prefix)?;
        let response = self
            .state
            .with_token_retry(|| {
                Box::pin(async {
                    let mut auth = self.state.auth_client()?;
                    auth.role_grant_permission(name.to_string(), permission.clone())
                        .await
                        .map_err(Error::from)
                })
            })
            .await?;
        Ok(AuthResponse::from(response))
    }

    /// Revoke a role's permission on exactly this key and range end — the
    /// same selectors as the grant computed them. A permission that does
    /// not match is [`Error::RequestRejected`] with `FAILED_PRECONDITION`.
    pub async fn auth_role_revoke_permission(
        &self,
        name: &str,
        key: &[u8],
        range_end: Option<&[u8]>,
        prefix: bool,
    ) -> Result<AuthResponse, Error> {
        self.check_usable()?;
        validate_name(name, "role")?;
        if key.is_empty() {
            return Err(Error::InvalidArgument(
                "the permission `key` must not be empty".to_string(),
            ));
        }
        validate_range(key, range_end, prefix)?;
        let options = revoke_options(range_end, prefix);
        let key = key.to_vec();
        let response = self
            .state
            .with_token_retry(|| {
                Box::pin(async {
                    let mut auth = self.state.auth_client()?;
                    auth.role_revoke_permission(name.to_string(), key.clone(), options.clone())
                        .await
                        .map_err(Error::from)
                })
            })
            .await?;
        Ok(AuthResponse::from(response))
    }

    /// The members of the cluster as the answering member knows them. A
    /// registered member that never started carries an empty name and no
    /// client URLs.
    pub async fn member_list(&self) -> Result<Vec<Member>, Error> {
        self.check_usable()?;
        let response = self
            .state
            .with_token_retry(|| {
                Box::pin(async {
                    let mut cluster = self.state.cluster_client()?;
                    cluster.member_list().await.map_err(Error::from)
                })
            })
            .await?;
        Ok(response.members().iter().map(Member::from).collect())
    }

    /// Register a new member with the given peer URLs and return it: an
    /// identifier assigned by etcd, an empty name and no client URLs —
    /// its etcd process is started by the caller against those URLs. With
    /// `learner` the member joins without a vote, outside the quorum, and
    /// must be promoted once it has caught up. etcd rejects a peer URL
    /// another member already uses (`FAILED_PRECONDITION`), a second
    /// learner, and malformed URLs (`INVALID_ARGUMENT`); with one member
    /// down the change is refused as an unhealthy cluster.
    pub async fn member_add(&self, peer_urls: &[String], learner: bool) -> Result<Member, Error> {
        self.check_usable()?;
        if peer_urls.is_empty() {
            return Err(Error::InvalidArgument(
                "at least one peer URL is required".to_string(),
            ));
        }
        let options = learner.then(|| MemberAddOptions::new().with_is_learner());
        let response = self
            .state
            .with_token_retry(|| {
                let options = options.clone();
                Box::pin(async move {
                    let mut cluster = self.state.cluster_client()?;
                    cluster
                        .member_add(peer_urls.to_vec(), options)
                        .await
                        .map_err(Error::from)
                })
            })
            .await?;
        response
            .member()
            .map(Member::from)
            .ok_or_else(|| Error::Internal("etcd returned no added member".to_string()))
    }

    /// Remove a member; etcd completes the removal, and the member's
    /// process exits on its own. Returns the members that remain. A
    /// change that would leave the cluster without a quorum is refused.
    pub async fn member_remove(&self, member_id: u64) -> Result<Vec<Member>, Error> {
        self.check_usable()?;
        validate_member_id(member_id)?;
        let response = self
            .state
            .with_token_retry(|| {
                Box::pin(async {
                    let mut cluster = self.state.cluster_client()?;
                    cluster.member_remove(member_id).await.map_err(Error::from)
                })
            })
            .await?;
        Ok(response.members().iter().map(Member::from).collect())
    }

    /// Replace the peer URLs of a member, which keeps running; to serve
    /// the new URLs its process is restarted by the caller. Returns the
    /// members after the change. An unknown identifier is
    /// [`Error::RequestRejected`] with `NOT_FOUND`.
    pub async fn member_update(
        &self,
        member_id: u64,
        peer_urls: &[String],
    ) -> Result<Vec<Member>, Error> {
        self.check_usable()?;
        validate_member_id(member_id)?;
        if peer_urls.is_empty() {
            return Err(Error::InvalidArgument(
                "at least one peer URL is required".to_string(),
            ));
        }
        let urls = peer_urls.to_vec();
        let response = self
            .state
            .with_token_retry(|| {
                let urls = urls.clone();
                Box::pin(async move {
                    let mut cluster = self.state.cluster_client()?;
                    cluster
                        .member_update(member_id, urls)
                        .await
                        .map_err(Error::from)
                })
            })
            .await?;
        Ok(response.members().iter().map(Member::from).collect())
    }

    /// Turn a learner that has started and caught up with the leader into
    /// a voting member; returns the members after the change. etcd
    /// refuses a learner that is not in sync and a member that already
    /// votes (`FAILED_PRECONDITION`).
    pub async fn member_promote(&self, member_id: u64) -> Result<Vec<Member>, Error> {
        self.check_usable()?;
        validate_member_id(member_id)?;
        let response = self
            .state
            .with_token_retry(|| {
                Box::pin(async {
                    let mut cluster = self.state.cluster_client()?;
                    cluster.member_promote(member_id).await.map_err(Error::from)
                })
            })
            .await?;
        Ok(response.members().iter().map(Member::from).collect())
    }

    /// The status of the member that answered the call. Without
    /// `endpoint` it is one of the `connect` addresses, chosen by the
    /// connection; with `endpoint` — that exact member. Every active
    /// alarm appears in `errors` with etcd's own text.
    pub async fn status(&self, endpoint: Option<&str>) -> Result<Status, Error> {
        self.check_usable()?;
        let response = self
            .state
            .with_token_retry(|| {
                let endpoint = endpoint.map(str::to_string);
                Box::pin(async move {
                    let mut maintenance = self
                        .state
                        .client_for(endpoint.as_deref())
                        .await?
                        .maintenance_client();
                    maintenance.status().await.map_err(Error::from)
                })
            })
            .await?;
        Ok(Status::from(response))
    }

    /// Rebuild the database of the member that answered the call,
    /// returning the freed space to the disk; returns `None`. The member
    /// serves no requests while the operation runs: calls to it finish
    /// once it is over, not with an error. A learner is refused with
    /// [`Error::Unavailable`].
    pub async fn defragment(&self, endpoint: Option<&str>) -> Result<(), Error> {
        self.check_usable()?;
        self.state
            .with_token_retry(|| {
                let endpoint = endpoint.map(str::to_string);
                Box::pin(async move {
                    let mut maintenance = self
                        .state
                        .client_for(endpoint.as_deref())
                        .await?
                        .maintenance_client();
                    maintenance.defragment().await.map_err(Error::from)
                })
            })
            .await?;
        Ok(())
    }

    /// The hash of all keys up to `revision` inclusive, as the member
    /// `endpoint` names, with the compaction boundary of the moment. A
    /// revision below one is an [`Error::InvalidArgument`]; etcd refuses
    /// a compacted or a future revision with `OUT_OF_RANGE`.
    pub async fn hash_kv(
        &self,
        revision: i64,
        endpoint: Option<&str>,
    ) -> Result<HashKVResponse, Error> {
        self.check_usable()?;
        if revision < 1 {
            return Err(Error::InvalidArgument(
                "revision must be one or greater".to_string(),
            ));
        }
        let response = self
            .state
            .with_token_retry(|| {
                let endpoint = endpoint.map(str::to_string);
                Box::pin(async move {
                    let mut maintenance = self
                        .state
                        .client_for(endpoint.as_deref())
                        .await?
                        .maintenance_client();
                    maintenance.hash_kv(revision).await.map_err(Error::from)
                })
            })
            .await?;
        Ok(HashKVResponse::from(response))
    }

    /// The active alarms of the cluster. etcd ignores a member filter on
    /// this read, so there is none to pass.
    pub async fn alarms(&self) -> Result<Vec<Alarm>, Error> {
        self.check_usable()?;
        let response = self
            .state
            .with_token_retry(|| {
                Box::pin(async {
                    let mut maintenance = self.state.maintenance_client()?;
                    maintenance
                        .alarm(AlarmAction::Get, AlarmType::None, None)
                        .await
                        .map_err(Error::from)
                })
            })
            .await?;
        Ok(response.alarms().iter().map(Alarm::from).collect())
    }

    /// Disarm `alarm` — the exact member and type pair etcd raised — or,
    /// without one, every active alarm one by one: etcd silently ignores
    /// a request for "all members, all types". Returns the alarms etcd
    /// reported as disarmed. Disarming does not free any space: while the
    /// database is over its quota the next write raises `NOSPACE` again.
    pub async fn disarm_alarm(&self, alarm: Option<&Alarm>) -> Result<Vec<Alarm>, Error> {
        self.check_usable()?;
        match alarm {
            Some(alarm) => self.disarm_one(alarm).await,
            None => {
                let mut disarmed = Vec::new();
                for alarm in self.alarms().await? {
                    disarmed.extend(self.disarm_one(&alarm).await?);
                }
                Ok(disarmed)
            }
        }
    }

    /// Disarm one alarm; etcd answers with the alarms it actually
    /// removed — an already-gone alarm comes back as an empty answer.
    async fn disarm_one(&self, alarm: &Alarm) -> Result<Vec<Alarm>, Error> {
        let alarm_type = match alarm.alarm.as_str() {
            "NOSPACE" => AlarmType::Nospace,
            "CORRUPT" => AlarmType::Corrupt,
            other => {
                return Err(Error::InvalidArgument(format!(
                    "alarm type {other:?} is not known to this version of the library"
                )));
            }
        };
        let member_id = alarm.member_id;
        let response = self
            .state
            .with_token_retry(|| {
                Box::pin(async move {
                    let mut options = AlarmOptions::new();
                    options.with_member(member_id);
                    let mut maintenance = self.state.maintenance_client()?;
                    maintenance
                        .alarm(AlarmAction::Deactivate, alarm_type, Some(options))
                        .await
                        .map_err(Error::from)
                })
            })
            .await?;
        Ok(response.alarms().iter().map(Alarm::from).collect())
    }

    /// Ask the leader to hand the leadership to `member_id`; returns
    /// `None`. etcd accepts the request only on its leader, so the leader
    /// among the `connect` addresses is found first: each is asked for
    /// its status, an unreachable one is skipped. When no reachable
    /// address reports a leader, the error is [`Error::InvalidArgument`]
    /// if at least one answered and the last network error otherwise.
    pub async fn move_leader(&self, member_id: u64) -> Result<(), Error> {
        self.check_usable()?;
        validate_member_id(member_id)?;
        // Right after a leader change the statuses still name the old
        // leader — the election takes up to the election timeout (one
        // second by default) and a heartbeat of quorum health besides;
        // the search repeats for about three seconds before concluding
        // the leader lives elsewhere.
        for attempt in 0..7 {
            if attempt > 0 {
                tokio::time::sleep(Duration::from_millis(500)).await;
            }
            let mut last_error: Option<Error> = None;
            let mut saw_status = false;
            for endpoint in self.state.endpoints.clone() {
                match self.status(Some(&endpoint)).await {
                    Ok(status) if status.header.member_id == status.leader => {
                        return self
                            .state
                            .with_token_retry(|| {
                                let endpoint = endpoint.clone();
                                Box::pin(async move {
                                    let mut maintenance = self
                                        .state
                                        .client_for(Some(&endpoint))
                                        .await?
                                        .maintenance_client();
                                    maintenance
                                        .move_leader(member_id)
                                        .await
                                        .map_err(Error::from)
                                })
                            })
                            .await
                            .map(|_| ());
                    }
                    Ok(_) => saw_status = true,
                    Err(error) => last_error = Some(error),
                }
            }
            match (saw_status, last_error) {
                (true, _) => continue,
                (false, Some(error)) => return Err(error),
                (false, None) => {
                    return Err(Error::InvalidArgument(
                        "`connect` has no addresses to look for the leader at".to_string(),
                    ));
                }
            }
        }
        Err(Error::InvalidArgument(
            "the leader is not among the addresses passed to `connect`".to_string(),
        ))
    }

    /// The snapshot of the database of the member that answered the call,
    /// as a stream of chunks: up to 32 KiB each, with the SHA-256 of
    /// everything before them as the last, 32-byte one. Written one after
    /// another, the chunks form the database file the etcd tools accept.
    /// Dropping the stream cancels the download.
    pub async fn snapshot(
        &self,
        endpoint: Option<&str>,
    ) -> Result<crate::snapshot::SnapshotStream, Error> {
        self.check_usable()?;
        let streaming = self
            .state
            .with_token_retry(|| {
                let endpoint = endpoint.map(str::to_string);
                Box::pin(async move {
                    let mut maintenance = self
                        .state
                        .client_for(endpoint.as_deref())
                        .await?
                        .maintenance_client();
                    maintenance.snapshot().await.map_err(Error::from)
                })
            })
            .await?;
        Ok(crate::snapshot::SnapshotStream::new(streaming))
    }

    /// Close the client. Later operations return [`Error::ClientClosed`].
    ///
    /// The connection is closed by dropping the underlying client; calls
    /// already in flight hold clones and finish normally. Closing is
    /// idempotent. An open keep-alive stream keeps renewing, but its
    /// stale-token recovery has nothing to authenticate with any more.
    pub fn close(&self) {
        self.closed.store(true, Ordering::SeqCst);
        self.state.inner.lock().unwrap().take();
        self.state.pinned.lock().unwrap().clear();
    }

    /// The checks every operation runs before touching the connection.
    fn check_usable(&self) -> Result<(), Error> {
        self.guard.check()?;
        if self.closed.load(Ordering::SeqCst) {
            return Err(Error::ClientClosed);
        }
        Ok(())
    }
}

/// A cluster member is identified by a positive identifier etcd assigned;
/// zero and saturated values never are one. `u64::MAX` passes here and
/// fails at etcd as `NOT_FOUND`.
fn validate_member_id(member_id: u64) -> Result<(), Error> {
    if member_id == 0 {
        return Err(Error::InvalidArgument(
            "member_id must be a positive identifier".to_string(),
        ));
    }
    Ok(())
}

/// Open the crate's keep-alive exchange for the lease: the crate sends the
/// first renewal and consumes its answer, so one more renewal runs here
/// for the confirmation the caller sees. A non-positive remaining TTL
/// means the lease is gone. Both the opening and the recovery of the
/// keep-alive loop use it.
pub(crate) async fn open_keep_alive_exchange(
    state: &ClientState,
    id: i64,
) -> Result<(CrateExchange, LeaseKeepAliveResponse), Error> {
    let mut lease = state.lease_client()?;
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
    Ok((
        CrateExchange { keeper, stream },
        LeaseKeepAliveResponse::from(response),
    ))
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
    use std::sync::Arc;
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
            state: Arc::new(super::ClientState {
                inner: Mutex::new(None),
                credentials: None,
                refresh_lock: tokio::sync::Mutex::new(()),
                refresh_generation: std::sync::atomic::AtomicU64::new(0),
                endpoints: Vec::new(),
                connect_options: None,
                pinned: Mutex::new(std::collections::HashMap::new()),
            }),
            guard,
            closed: AtomicBool::new(closed),
        }
    }

    /// A client state built by hand for endpoint selection tests: no
    /// shared connection, but a known endpoint list. The tests here stop
    /// before the wire: a pinned client would be a real crate connection.
    fn manual_state(endpoints: &[&str]) -> Arc<super::ClientState> {
        Arc::new(super::ClientState {
            inner: Mutex::new(None),
            credentials: None,
            refresh_lock: tokio::sync::Mutex::new(()),
            refresh_generation: std::sync::atomic::AtomicU64::new(0),
            endpoints: endpoints
                .iter()
                .map(|endpoint| endpoint.to_string())
                .collect(),
            connect_options: None,
            pinned: Mutex::new(std::collections::HashMap::new()),
        })
    }

    #[tokio::test]
    async fn endpoint_selection_is_checked_before_the_wire() {
        let state = manual_state(&["http://a:2379", "http://b:2379"]);
        // A foreign address is refused without any network touch: the
        // spell check runs before the pinned client would be created.
        let foreign =
            expect_err(async { state.client_for(Some("http://c:2379")).await.map(|_| ()) }).await;
        assert!(
            matches!(foreign, Error::InvalidArgument(_)),
            "got {foreign:?}"
        );
        assert!(state.pinned.lock().unwrap().is_empty());
        // Without an endpoint every operation uses the shared client;
        // nothing is pinned.
        let shared = expect_err(async { state.client_for(None).await.map(|_| ()) }).await;
        assert!(matches!(shared, Error::ClientClosed), "got {shared:?}");
        assert!(state.pinned.lock().unwrap().is_empty());
    }

    #[tokio::test]
    async fn a_closed_client_rejects_every_auth_operation() {
        let client = manual_client(ProcessGuard::new(), true);
        type PendingCase<'a> =
            std::pin::Pin<Box<dyn Future<Output = Result<(), Error>> + Send + 'a>>;
        let cases: Vec<PendingCase<'_>> = vec![
            Box::pin(async { client.auth_enable().await.map(|_| ()) }),
            Box::pin(async { client.auth_disable().await.map(|_| ()) }),
            Box::pin(async { client.auth_user_add("u", Some("p")).await.map(|_| ()) }),
            Box::pin(async { client.auth_user_get("u").await.map(|_| ()) }),
            Box::pin(async { client.auth_user_list().await.map(|_| ()) }),
            Box::pin(async { client.auth_user_delete("u").await.map(|_| ()) }),
            Box::pin(async { client.auth_user_change_password("u", "p").await.map(|_| ()) }),
            Box::pin(async { client.auth_user_grant_role("u", "r").await.map(|_| ()) }),
            Box::pin(async { client.auth_user_revoke_role("u", "r").await.map(|_| ()) }),
            Box::pin(async { client.auth_role_add("r").await.map(|_| ()) }),
            Box::pin(async { client.auth_role_get("r").await.map(|_| ()) }),
            Box::pin(async { client.auth_role_list().await.map(|_| ()) }),
            Box::pin(async { client.auth_role_delete("r").await.map(|_| ()) }),
            Box::pin(async {
                client
                    .auth_role_grant_permission("r", b"k", "READ", None, false)
                    .await
                    .map(|_| ())
            }),
            Box::pin(async {
                client
                    .auth_role_revoke_permission("r", b"k", None, false)
                    .await
                    .map(|_| ())
            }),
        ];
        for case in cases {
            let err = expect_err(case).await;
            assert!(matches!(err, Error::ClientClosed), "got {err:?}");
        }
    }

    #[tokio::test]
    async fn auth_arguments_are_checked_before_any_connection() {
        // A hand-built client without a connection: any early rejection
        // proves the check ran before the wire.
        let client = manual_client(ProcessGuard::new(), false);
        let empty_user = expect_err(client.auth_user_add("", Some("p"))).await;
        assert!(matches!(empty_user, Error::InvalidArgument(_)));
        // Both password shapes pass the argument check: a certificate-only
        // user and a user with the empty password.
        client.auth_user_add("u", None).await.unwrap_err();
        client.auth_user_add("u", Some("")).await.unwrap_err();
        let bad_role_name = expect_err(client.auth_user_grant_role("u", "")).await;
        assert!(matches!(bad_role_name, Error::InvalidArgument(_)));
        let empty_role_get = expect_err(client.auth_role_get("")).await;
        assert!(matches!(empty_role_get, Error::InvalidArgument(_)));
        let bad_perm_type =
            expect_err(client.auth_role_grant_permission("r", b"k", "ADMIN", None, false)).await;
        assert!(matches!(bad_perm_type, Error::InvalidArgument(_)));
        let empty_key =
            expect_err(client.auth_role_grant_permission("r", b"", "READ", None, false)).await;
        assert!(matches!(empty_key, Error::InvalidArgument(_)));
        let prefix_with_range =
            expect_err(client.auth_role_grant_permission("r", b"k", "READ", Some(b"z"), true))
                .await;
        assert!(matches!(prefix_with_range, Error::InvalidArgument(_)));
        let small_range =
            expect_err(client.auth_role_grant_permission("r", b"k", "READ", Some(b"k"), false))
                .await;
        assert!(matches!(small_range, Error::InvalidArgument(_)));
        let revoke_empty_key =
            expect_err(client.auth_role_revoke_permission("r", b"", None, false)).await;
        assert!(matches!(revoke_empty_key, Error::InvalidArgument(_)));
    }

    #[tokio::test]
    async fn empty_endpoints_are_invalid_arguments() {
        let err = expect_err(Client::connect(&[], None, None)).await;
        assert!(matches!(err, Error::InvalidArgument(_)));
    }

    #[tokio::test]
    async fn cluster_arguments_are_checked_before_any_connection() {
        // A hand-built client without a connection: any early rejection
        // proves the check ran before the wire.
        let client = manual_client(ProcessGuard::new(), false);
        let empty_add = expect_err(client.member_add(&[], false)).await;
        assert!(
            matches!(empty_add, Error::InvalidArgument(_)),
            "got {empty_add:?}"
        );
        let empty_update = expect_err(client.member_update(1, &[])).await;
        assert!(
            matches!(empty_update, Error::InvalidArgument(_)),
            "got {empty_update:?}"
        );
        for err in [
            expect_err(client.member_remove(0)).await,
            expect_err(client.member_update(0, &["http://m:2380".to_string()])).await,
            expect_err(client.member_promote(0)).await,
        ] {
            assert!(matches!(err, Error::InvalidArgument(_)), "got {err:?}");
        }
        // A saturated identifier passes the argument check and stops at
        // the missing connection instead.
        for err in [
            expect_err(client.member_add(&["http://m:2380".to_string()], true)).await,
            expect_err(client.member_remove(u64::MAX)).await,
            expect_err(client.member_update(u64::MAX, &["http://m:2380".to_string()])).await,
            expect_err(client.member_promote(u64::MAX)).await,
        ] {
            assert!(matches!(err, Error::ClientClosed), "got {err:?}");
        }
    }

    #[tokio::test]
    async fn a_closed_client_rejects_every_cluster_operation() {
        let client = manual_client(ProcessGuard::new(), true);
        for err in [
            expect_err(client.member_list()).await,
            expect_err(client.member_add(&["http://m:2380".to_string()], false)).await,
            expect_err(client.member_remove(1)).await,
            expect_err(client.member_update(1, &["http://m:2380".to_string()])).await,
            expect_err(client.member_promote(1)).await,
            expect_err(client.status(None)).await,
            expect_err(client.defragment(None)).await,
            expect_err(client.hash_kv(1, None)).await,
            expect_err(client.alarms()).await,
            expect_err(client.disarm_alarm(None)).await,
            expect_err(client.move_leader(1)).await,
        ] {
            assert!(matches!(err, Error::ClientClosed), "got {err:?}");
        }
    }

    #[tokio::test]
    async fn maintenance_arguments_are_checked_before_any_connection() {
        let client = manual_client(ProcessGuard::new(), false);
        for err in [
            expect_err(client.hash_kv(0, None)).await,
            expect_err(client.hash_kv(-1, None)).await,
            expect_err(client.move_leader(0)).await,
        ] {
            assert!(matches!(err, Error::InvalidArgument(_)), "got {err:?}");
        }
        // A positive revision and identifier pass the argument check and
        // stop at the missing connection: the hash goes to the shared
        // client, the leader search needs a closed client to stay off
        // the wire (the search itself needs real endpoints — the
        // integration suite covers it).
        let err = expect_err(client.hash_kv(1, None)).await;
        assert!(matches!(err, Error::ClientClosed), "got {err:?}");
        let closed = manual_client(ProcessGuard::new(), true);
        let err = expect_err(closed.move_leader(u64::MAX)).await;
        assert!(matches!(err, Error::ClientClosed), "got {err:?}");
    }

    #[tokio::test]
    async fn unparsable_endpoint_is_invalid_argument() {
        let err = expect_err(Client::connect(&["http://a b"], None, None)).await;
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
