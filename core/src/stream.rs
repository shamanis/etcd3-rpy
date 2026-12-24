//! The streams: a reader task that never touches Python, a bounded buffer,
//! and supervision that guarantees the consumer always terminates.
//!
//! [`StreamCore`] is the machinery both streams share: the buffer, the wake
//! channel, the sticky terminal outcome and the reader/supervisor task
//! pair. Over it, [`EventStream`] delivers watch events (with delivery
//! permits as back pressure and a delivered-revision counter) and
//! [`KeepAliveStream`] delivers lease renewals (renewing on a timer, so
//! the buffer never gates the lease's life). The consumer pops the buffer
//! synchronously and, when it is empty, awaits the token. A supervisor
//! watches the reader: whatever way the reader ends — clean end, error, or
//! panic — exactly one terminal item lands in the buffer, so the consumer
//! never waits forever. The terminal outcome also sticks in the core:
//! once the stream is over, every further check repeats the same outcome
//! instead of reporting an empty buffer.

use std::collections::VecDeque;
use std::future::Future;
use std::pin::Pin;
use std::sync::atomic::{AtomicBool, AtomicI64, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use etcd_client;
use etcd_client::WatchStream as CrateStream;

use crate::client::{ClientState, open_keep_alive_exchange};
use crate::error::{Error, is_stale_token};
use crate::model::{Event, LeaseKeepAliveResponse};

/// How many events may sit in the watch buffer: the reader stops reading
/// the wire when the limit is reached and resumes as the consumer drains.
pub const BUFFER_LIMIT: usize = 4096;

/// How many renewal answers may sit in the keep-alive buffer. Unlike the
/// watch buffer this one never gates its reader: unread answers are
/// evicted oldest-first, because a lease must keep being renewed whether
/// or not anybody reads about it.
pub const KEEP_ALIVE_BUFFER_LIMIT: usize = 4096;

/// How long closing may take before the waiter gives up. Aborting the
/// reader finishes promptly; the bound only guards against a stuck join.
const CLOSE_TIMEOUT: Duration = Duration::from_secs(1);

/// How long to wait for the final status of a keep-alive stream whose send
/// side already failed. By the time a send fails, etcd has already sent
/// the status of the rejected stream — the wait only covers its delivery;
/// a hard network cut delivers nothing, and the break keeps its
/// `Unavailable` class.
const FINAL_STATUS_TIMEOUT: Duration = Duration::from_millis(250);

/// The reason text for a cancellation etcd sent without one.
const EMPTY_CANCEL_REASON: &str = "etcd cancelled the watcher without a reason";

/// One item of a stream buffer, as the reader and the supervisor produce
/// and the consumer consumes. The trait lets [`StreamCore`] serve both
/// kinds of stream without knowing their item shapes.
pub(crate) trait BufferItem: Send + 'static {
    /// True when the item ends the stream.
    fn is_terminal(&self) -> bool;

    /// The failure a terminal item carries; `None` for a clean end.
    fn terminal_error(&self) -> Option<Error>;

    /// Build the terminal item of a failure.
    fn failed(err: Error) -> Self;

    /// Build the clean-end terminal item.
    fn ended() -> Self;
}

/// What [`StreamCore::try_pop`] found in the buffer.
#[derive(Debug)]
pub enum Popped<T> {
    /// A live item; never a terminal one — those come back as [`Popped::Ended`].
    Item(T),
    /// The stream has terminated; the error, when present, is the reason.
    Ended(Option<Error>),
    /// The buffer is empty and the stream is live: await the wake-up.
    Pending,
}

/// The machinery two streams share: the buffer, the wake channel, the
/// sticky terminal outcome and the task pair. Everything is interior
/// mutable, so one instance is shared as `Arc` between the tasks and the
/// consumer.
pub(crate) struct StreamCore<T> {
    buffer: Mutex<VecDeque<T>>,
    /// The terminal outcome, recorded once and repeated afterwards:
    /// `None` inside the outer option while the stream is live, `Some(None)`
    /// for a clean end and `Some(Some(error))` for a failure.
    terminal: Mutex<Option<Option<Error>>>,
    /// The sender half of the wake channel, held until the reader spawns.
    wake_tx: Mutex<Option<tokio::sync::mpsc::Sender<()>>>,
    wake_rx: Arc<tokio::sync::Mutex<tokio::sync::mpsc::Receiver<()>>>,
    tasks: Mutex<Option<Tasks>>,
    closed: AtomicBool,
}

/// The reader handles: absent until the reader tasks are spawned.
struct Tasks {
    inner_abort: tokio::task::AbortHandle,
    outer_abort: tokio::task::AbortHandle,
    join: Mutex<Option<tokio::task::JoinHandle<()>>>,
}

impl<T: BufferItem> StreamCore<T> {
    pub(crate) fn new() -> Self {
        let (wake_tx, wake_rx) = tokio::sync::mpsc::channel(1);
        Self {
            buffer: Mutex::new(VecDeque::new()),
            terminal: Mutex::new(None),
            wake_tx: Mutex::new(Some(wake_tx)),
            wake_rx: Arc::new(tokio::sync::Mutex::new(wake_rx)),
            tasks: Mutex::new(None),
            closed: AtomicBool::new(false),
        }
    }

    /// Record the terminal outcome if it is not recorded yet; the first
    /// outcome wins. Readers record before pushing the terminal item, so
    /// the outcome is visible even if the consumer never pops it.
    pub(crate) fn record_outcome(&self, err: Option<Error>) {
        let mut terminal = self.terminal.lock().unwrap();
        if terminal.is_none() {
            *terminal = Some(err);
        }
    }

    /// Append a live item and wake the consumer.
    pub(crate) fn push(&self, item: T) {
        self.buffer.lock().unwrap().push_back(item);
        self.wake();
    }

    /// Append a live item, evicting the oldest live one when the buffer is
    /// full. Terminal items are never evicted and never displace anything:
    /// a reader pushes them once and stops.
    pub(crate) fn push_evicting(&self, item: T, limit: usize) {
        {
            let mut buffer = self.buffer.lock().unwrap();
            if buffer.len() >= limit
                && let Some(oldest) = buffer.iter().position(|item| !item.is_terminal())
            {
                buffer.remove(oldest);
            }
            buffer.push_back(item);
        }
        self.wake();
    }

    /// True when a terminal item already sits in the buffer or the outcome
    /// is recorded.
    fn has_terminal(&self) -> bool {
        if self.terminal.lock().unwrap().is_some() {
            return true;
        }
        self.buffer
            .lock()
            .unwrap()
            .iter()
            .any(|item| item.is_terminal())
    }

    fn wake(&self) {
        if let Some(wake_tx) = self.wake_tx.lock().unwrap().as_ref() {
            let _ = wake_tx.try_send(());
        }
    }

    /// Pop the next buffered item without waiting. A terminal item records
    /// its outcome and comes back as [`Popped::Ended`]; when the buffer is
    /// empty, the recorded outcome repeats — that is what keeps a re-check
    /// from spinning.
    pub(crate) fn try_pop(&self) -> Popped<T> {
        if self.closed.load(Ordering::SeqCst) {
            return Popped::Ended(None);
        }
        match self.buffer.lock().unwrap().pop_front() {
            Some(item) if item.is_terminal() => {
                let err = item.terminal_error();
                self.record_outcome(err.clone());
                Popped::Ended(err)
            }
            Some(item) => Popped::Item(item),
            None => match self.terminal.lock().unwrap().clone() {
                Some(outcome) => Popped::Ended(outcome),
                None => Popped::Pending,
            },
        }
    }

    /// Wait until the reader reports fresh data or terminates. Returns at
    /// once when the reader is already gone: the terminal item is then
    /// waiting in the buffer.
    pub(crate) async fn wait_wake(&self) {
        let mut rx = self.wake_rx.lock().await;
        let _ = rx.recv().await;
    }

    /// Take the wake sender out, making the double spawn impossible and
    /// leaving the channel to close when every task holding a clone ends —
    /// that is what wakes a consumer blocked on [`StreamCore::wait_wake`]
    /// at close time.
    pub(crate) fn take_wake(&self) -> Option<tokio::sync::mpsc::Sender<()>> {
        self.wake_tx.lock().unwrap().take()
    }

    /// Spawn the reader and its supervisor. The reader is responsible for
    /// pushing items and for waking; the supervisor guarantees the buffer
    /// ends with exactly one terminal item even when the reader panics.
    pub(crate) fn spawn_reader<F>(
        self: &Arc<Self>,
        reader: F,
        wake_tx: tokio::sync::mpsc::Sender<()>,
    ) where
        F: std::future::Future<Output = ()> + Send + 'static,
    {
        let inner = tokio::spawn(reader);
        let inner_abort = inner.abort_handle();
        let outer = tokio::spawn(supervise(inner, Arc::clone(self), wake_tx));
        let outer_abort = outer.abort_handle();
        *self.tasks.lock().unwrap() = Some(Tasks {
            inner_abort,
            outer_abort,
            join: Mutex::new(Some(outer)),
        });
    }

    /// Stop the reader and wait until it is really gone; further
    /// [`StreamCore::try_pop`] calls report a clean end.
    pub(crate) async fn close(&self) {
        self.closed.store(true, Ordering::SeqCst);
        self.record_outcome(None);
        let join = self
            .tasks
            .lock()
            .unwrap()
            .as_ref()
            .and_then(|tasks| tasks.join.lock().unwrap().take());
        if let Some(tasks) = self.tasks.lock().unwrap().as_ref() {
            tasks.inner_abort.abort();
            tasks.outer_abort.abort();
        }
        if let Some(join) = join {
            // The reader is aborted; joining is a formality unless something
            // is stuck, and then the timeout keeps the caller moving.
            let _ = tokio::time::timeout(CLOSE_TIMEOUT, join).await;
        }
    }

    #[cfg(test)]
    pub(crate) fn buffered_len(&self) -> usize {
        self.buffer.lock().unwrap().len()
    }
}

impl<T> StreamCore<T> {
    /// Stop the reader tasks without waiting. Called by the owners' `Drop`
    /// — a `Drop` on the core itself would be too late: the tasks hold
    /// `Arc`s of it, so its own drop only runs after they end.
    pub(crate) fn stop_tasks(&self) {
        self.closed.store(true, Ordering::SeqCst);
        if let Some(tasks) = self.tasks.lock().unwrap().as_ref() {
            tasks.inner_abort.abort();
            tasks.outer_abort.abort();
        }
    }
}

impl<T> Drop for StreamCore<T> {
    fn drop(&mut self) {
        self.stop_tasks();
    }
}

/// Guarantee that the buffer always ends with exactly one terminal item.
async fn supervise<T: BufferItem>(
    inner: tokio::task::JoinHandle<()>,
    core: Arc<StreamCore<T>>,
    wake_tx: tokio::sync::mpsc::Sender<()>,
) {
    let outcome = inner.await;
    if !core.has_terminal() {
        let item = match outcome {
            // A reader that returns without a terminal item is a bug; still,
            // the consumer must not hang.
            Ok(()) => T::ended(),
            Err(err) => {
                let err = Error::Internal(format!("stream reader task failed: {err}"));
                core.record_outcome(Some(err.clone()));
                T::failed(err)
            }
        };
        if item.terminal_error().is_none() {
            core.record_outcome(None);
        }
        core.push(item);
        let _ = wake_tx.try_send(());
    }
}

/// One item handed from the watch reader towards the consumer. An event
/// carries its buffer permit: the permit lives while the event sits in the
/// buffer and is released when the consumer pops it — that is the back
/// pressure.
#[derive(Debug)]
pub(crate) enum Item {
    Event(Event, tokio::sync::OwnedSemaphorePermit),
    Failed(Error),
    Ended,
}

impl BufferItem for Item {
    fn is_terminal(&self) -> bool {
        !matches!(self, Item::Event(..))
    }

    fn terminal_error(&self) -> Option<Error> {
        match self {
            Item::Event(..) => None,
            Item::Failed(err) => Some(err.clone()),
            Item::Ended => None,
        }
    }

    fn failed(err: Error) -> Self {
        Item::Failed(err)
    }

    fn ended() -> Self {
        Item::Ended
    }
}

/// What [`EventStream::try_next`] found in the buffer.
#[derive(Debug)]
pub enum Next {
    /// An event is ready.
    Event(Event),
    /// The stream has terminated; the error, when present, is the reason.
    Ended(Option<Error>),
    /// The buffer is empty: await [`EventStream::wait_wake`].
    Pending,
}

/// The stream of watch messages the reader consumes. Split into a trait so
/// tests can drive the reader with sources that never touch the network.
pub(crate) trait MessageSource: Send + 'static {
    fn message(
        &mut self,
    ) -> impl std::future::Future<
        Output = Result<Option<etcd_client::WatchResponse>, etcd_client::Error>,
    > + Send;
}

pub(crate) struct CrateSource(pub(crate) CrateStream);

impl MessageSource for CrateSource {
    async fn message(&mut self) -> Result<Option<etcd_client::WatchResponse>, etcd_client::Error> {
        self.0.message().await
    }
}

/// State specific to the watch: delivery permits for back pressure and the
/// highest delivered revision.
struct WatchState {
    permits: Arc<tokio::sync::Semaphore>,
    delivered: Arc<AtomicI64>,
}

/// An unbounded stream of watch events with Rust-side buffering.
pub struct EventStream {
    core: Arc<StreamCore<Item>>,
    state: WatchState,
}

impl EventStream {
    /// A stream that knows through which revision every matching change is
    /// delivered: the base the watcher was confirmed with. The reader tasks
    /// start later, with [`EventStream::spawn`].
    pub(crate) fn new(base: i64) -> Self {
        Self::with_limit(base, BUFFER_LIMIT)
    }

    /// Fill the buffer with the events the confirmation response already
    /// carried. Called before the reader starts, so no other producer can
    /// reorder them; the delivered revision moves with them.
    pub(crate) async fn prime(&self, events: Vec<Event>) {
        for event in events {
            let revision = event.kv.as_ref().map(|kv| kv.mod_revision);
            let permit = match Arc::clone(&self.state.permits).acquire_owned().await {
                Ok(permit) => permit,
                // The semaphore is never closed; a failure means the runtime
                // is shutting down.
                Err(_) => return,
            };
            if let Some(revision) = revision {
                self.state.delivered.fetch_max(revision, Ordering::SeqCst);
            }
            self.core.push(Item::Event(event, permit));
        }
    }

    /// Spawn the reader and its supervisor over any message source.
    pub(crate) fn spawn<S: MessageSource>(&mut self, source: S) {
        // The channel exists since construction; spawning twice would leave
        // the second reader without a wake sender.
        let Some(wake_tx) = self.core.take_wake() else {
            debug_assert!(false, "the reader is already spawned");
            return;
        };
        let read = read_loop(
            source,
            self.state.clone_state(),
            Arc::clone(&self.core),
            wake_tx.clone(),
        );
        self.core.spawn_reader(read, wake_tx);
    }

    /// Take the next buffered item without waiting.
    pub fn try_next(&self) -> Next {
        match self.core.try_pop() {
            Popped::Item(Item::Event(event, _permit)) => Next::Event(event),
            // The core resolves terminal items itself; this arm is an
            // internal invariant.
            Popped::Item(_) => unreachable!("terminal items come back as Ended"),
            Popped::Ended(err) => Next::Ended(err),
            Popped::Pending => Next::Pending,
        }
    }

    /// Wait until the reader reports fresh data or terminates. Returns at
    /// once when the reader is already gone: the terminal item is then
    /// waiting in the buffer.
    pub async fn wait_wake(&self) {
        self.core.wait_wake().await;
    }

    /// Stop the reader and wait until it is really gone; further
    /// [`EventStream::try_next`] calls report a clean end.
    pub async fn close(&self) {
        self.core.close().await;
    }

    /// The highest revision through which every matching change is already
    /// received. It can run ahead of what the consumer has processed: for
    /// checkpoints use the `mod_revision` of the handled event.
    pub fn revision(&self) -> i64 {
        self.state.delivered.load(Ordering::SeqCst)
    }

    /// The revision to resume a fresh watch from: [`EventStream::revision`]
    /// plus one.
    pub fn resume_revision(&self) -> i64 {
        self.state.delivered.load(Ordering::SeqCst) + 1
    }

    /// A stream with a buffer of the given size; tests use a tiny one to
    /// exercise back pressure.
    fn with_limit(base: i64, limit: usize) -> Self {
        Self {
            core: Arc::new(StreamCore::new()),
            state: WatchState {
                permits: Arc::new(tokio::sync::Semaphore::new(limit)),
                delivered: Arc::new(AtomicI64::new(base)),
            },
        }
    }

    #[cfg(test)]
    fn buffered_len(&self) -> usize {
        self.core.buffered_len()
    }
}

impl WatchState {
    fn clone_state(&self) -> WatchState {
        WatchState {
            permits: Arc::clone(&self.permits),
            delivered: Arc::clone(&self.delivered),
        }
    }
}

impl Drop for EventStream {
    fn drop(&mut self) {
        // Stop the tasks without waiting: nobody can await in `drop`.
        self.core.stop_tasks();
    }
}

async fn read_loop<S: MessageSource>(
    mut source: S,
    state: WatchState,
    core: Arc<StreamCore<Item>>,
    wake_tx: tokio::sync::mpsc::Sender<()>,
) {
    loop {
        match source.message().await {
            Ok(Some(response)) => {
                // The server cancelled the watcher: its reason decides the
                // error the consumer sees.
                if response.canceled() {
                    let err = cancel_error(&response);
                    core.record_outcome(Some(err.clone()));
                    core.push(Item::Failed(err));
                    let _ = wake_tx.try_send(());
                    return;
                }
                for event in response.events() {
                    // Back pressure: one permit per buffered event, held
                    // until the consumer pops it.
                    let permit = match Arc::clone(&state.permits).acquire_owned().await {
                        Ok(permit) => permit,
                        // The semaphore is never closed; a failure means
                        // the runtime is shutting down.
                        Err(_) => return,
                    };
                    let event = Event::from(event);
                    if let Some(kv) = &event.kv {
                        state.delivered.fetch_max(kv.mod_revision, Ordering::SeqCst);
                    }
                    core.push(Item::Event(event, permit));
                    let _ = wake_tx.try_send(());
                }
            }
            // The server closed the stream: a break, not a clean end — the
            // consumer resumes with a fresh watch.
            Ok(None) => {
                let err = Error::WatchInterrupted {
                    resume_revision: state.delivered.load(Ordering::SeqCst) + 1,
                    message: "the watch stream was closed by etcd".to_string(),
                };
                core.record_outcome(Some(err.clone()));
                core.push(Item::Failed(err));
                let _ = wake_tx.try_send(());
                return;
            }
            Err(err) => {
                let mapped = Error::from(err);
                let outcome = if mapped.is_disconnect() {
                    Error::WatchInterrupted {
                        resume_revision: state.delivered.load(Ordering::SeqCst) + 1,
                        message: mapped.to_string(),
                    }
                } else {
                    mapped
                };
                core.record_outcome(Some(outcome.clone()));
                core.push(Item::Failed(outcome));
                let _ = wake_tx.try_send(());
                return;
            }
        }
    }
}

/// One item of the keep-alive buffer.
#[derive(Debug)]
pub enum KeepAliveItem {
    Renewal(LeaseKeepAliveResponse),
    Failed(Error),
    Ended,
}

impl BufferItem for KeepAliveItem {
    fn is_terminal(&self) -> bool {
        !matches!(self, KeepAliveItem::Renewal(..))
    }

    fn terminal_error(&self) -> Option<Error> {
        match self {
            KeepAliveItem::Renewal(..) => None,
            KeepAliveItem::Failed(err) => Some(err.clone()),
            KeepAliveItem::Ended => None,
        }
    }

    fn failed(err: Error) -> Self {
        KeepAliveItem::Failed(err)
    }

    fn ended() -> Self {
        KeepAliveItem::Ended
    }
}

/// What [`KeepAliveStream::try_next`] found in the buffer.
#[derive(Debug)]
pub enum KeepAliveNext {
    /// A confirmed renewal.
    Renewal(LeaseKeepAliveResponse),
    /// The stream has terminated; the error, when present, is the reason.
    Ended(Option<Error>),
    /// The buffer is empty and the stream is live: await the wake-up.
    Pending,
}

/// The renewal half of a keep-alive stream: the request sender and the
/// response receiver of one gRPC stream. Split into a trait so tests can
/// drive the renewal loop without the network.
pub(crate) trait RenewalExchange: Send + 'static {
    fn renew(&mut self)
    -> impl std::future::Future<Output = Result<(), etcd_client::Error>> + Send;

    fn next_response(
        &mut self,
    ) -> impl std::future::Future<
        Output = Result<Option<etcd_client::LeaseKeepAliveResponse>, etcd_client::Error>,
    > + Send;
}

/// The exchange over the client crate's keeper and stream.
pub(crate) struct CrateExchange {
    pub(crate) keeper: etcd_client::LeaseKeeper,
    pub(crate) stream: etcd_client::LeaseKeepAliveStream,
}

impl RenewalExchange for CrateExchange {
    async fn renew(&mut self) -> Result<(), etcd_client::Error> {
        self.keeper.keep_alive().await
    }

    async fn next_response(
        &mut self,
    ) -> Result<Option<etcd_client::LeaseKeepAliveResponse>, etcd_client::Error> {
        self.stream.message().await
    }
}

/// The renewing loop: every `interval` seconds it queues a renewal and
/// buffers the confirmed answer. A renewal answer with a non-positive TTL
/// means the lease is gone; a closed stream, a failed send or a transport
/// error is a break — a failed send always means the gRPC call itself has
/// ended, because the deliberate stops abort this task before any send.
/// When etcd refuses a renewal because the token is stale and a reopener
/// is on board, the loop re-authenticates and reopens the exchange
/// instead of ending the stream; the schedule does not reset.
async fn keep_alive_loop<E: RenewalExchange>(
    mut exchange: E,
    interval: Duration,
    limit: usize,
    core: Arc<StreamCore<KeepAliveItem>>,
    wake_tx: tokio::sync::mpsc::Sender<()>,
    reopener: Option<Arc<dyn Reopener<E>>>,
) {
    let mut tick = tokio::time::interval(interval);
    tick.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
    // The first tick fires at once, but the crate has renewed during the
    // opening; the schedule starts after that.
    tick.tick().await;
    loop {
        tick.tick().await;
        if let Err(err) = exchange.renew().await {
            // The gRPC call itself has ended. A rejected keep-alive stream
            // still carries its final status on the read side — read it
            // briefly before classifying the break; a hard network cut
            // delivers nothing in time.
            let outcome =
                match tokio::time::timeout(FINAL_STATUS_TIMEOUT, exchange.next_response()).await {
                    Ok(Err(status_err)) => {
                        let mapped = Error::from(status_err);
                        // The final status of a hard cut is the transport's
                        // own h2 error: same class as the read-side break.
                        if mapped.is_disconnect() {
                            Error::Unavailable(format!("the keep-alive stream broke: {mapped}"))
                        } else {
                            mapped
                        }
                    }
                    _ => Error::Unavailable(format!("the keep-alive renewal failed: {err}")),
                };
            match recover_or_outcome(&reopener, outcome).await {
                Ok(fresh) => {
                    exchange = fresh;
                    continue;
                }
                Err(terminal) => return end(&core, &wake_tx, terminal),
            }
        }
        match exchange.next_response().await {
            Ok(Some(response)) if response.ttl() > 0 => {
                core.push_evicting(
                    KeepAliveItem::Renewal(LeaseKeepAliveResponse::from(response)),
                    limit,
                );
                let _ = wake_tx.try_send(());
            }
            Ok(Some(response)) => {
                let err = Error::LeaseExpired {
                    message: format!("etcd reports the lease {} as gone", response.id()),
                };
                return end(&core, &wake_tx, err);
            }
            // The server closed the stream: a break — a fresh keep-alive is
            // the caller's decision, the lease expires meanwhile.
            Ok(None) => {
                let err =
                    Error::Unavailable("the keep-alive stream was closed by etcd".to_string());
                return end(&core, &wake_tx, err);
            }
            Err(err) => {
                let mapped = Error::from(err);
                let outcome = if mapped.is_disconnect() {
                    Error::Unavailable(format!("the keep-alive stream broke: {mapped}"))
                } else {
                    mapped
                };
                match recover_or_outcome(&reopener, outcome).await {
                    Ok(fresh) => {
                        exchange = fresh;
                        continue;
                    }
                    Err(terminal) => return end(&core, &wake_tx, terminal),
                }
            }
        }
    }
}

/// Record the terminal outcome and wake the consumer once.
fn end(
    core: &Arc<StreamCore<KeepAliveItem>>,
    wake_tx: &tokio::sync::mpsc::Sender<()>,
    outcome: Error,
) {
    core.record_outcome(Some(outcome.clone()));
    core.push(KeepAliveItem::Failed(outcome));
    let _ = wake_tx.try_send(());
}

/// With a reopener on board and a stale-token failure, re-authenticate and
/// reopen the exchange; anything else — and any recovery failure — is the
/// terminal error.
async fn recover_or_outcome<E: RenewalExchange>(
    reopener: &Option<Arc<dyn Reopener<E>>>,
    outcome: Error,
) -> Result<E, Error> {
    if is_stale_token(&outcome)
        && let Some(opener) = reopener
    {
        return opener.recover(outcome).await;
    }
    Err(outcome)
}

/// Reopens a keep-alive exchange when etcd stops accepting the token:
/// re-authenticate with the stored credentials and open a fresh exchange.
/// The failure of either step — and a closed client, which has nothing to
/// authenticate with — ends the stream with that error.
pub(crate) trait Reopener<E: RenewalExchange>: Send + Sync + 'static {
    fn recover(
        &self,
        original: Error,
    ) -> Pin<Box<dyn Future<Output = Result<E, Error>> + Send + '_>>;
}

/// The production reopener over the shared client state.
pub(crate) struct LeaseOpener {
    pub(crate) state: Arc<ClientState>,
    pub(crate) id: i64,
}

impl Reopener<CrateExchange> for LeaseOpener {
    fn recover(
        &self,
        original: Error,
    ) -> Pin<Box<dyn Future<Output = Result<CrateExchange, Error>> + Send + '_>> {
        Box::pin(async move {
            if !self.state.recoverable() {
                // A closed client: nothing to re-authenticate with, the
                // stream ends with the stale-token failure itself.
                return Err(original);
            }
            self.state.refresh_token().await?;
            let (exchange, _answer) = open_keep_alive_exchange(&self.state, self.id).await?;
            Ok(exchange)
        })
    }
}

/// The stream of lease renewals: a Rust-side task renews the lease on a
/// timer, the consumer reads the confirmed answers. Renewal does not
/// depend on reading: closing the client does not stop it either — only
/// [`KeepAliveStream::close`], a context manager or dropping the last
/// reference does.
pub struct KeepAliveStream {
    id: i64,
    core: Arc<StreamCore<KeepAliveItem>>,
}

impl KeepAliveStream {
    pub(crate) fn new(id: i64) -> Self {
        Self {
            id,
            core: Arc::new(StreamCore::new()),
        }
    }

    /// The lease the stream renews.
    pub fn id(&self) -> i64 {
        self.id
    }

    /// Spawn the renewal loop over any exchange, without a reopener: the
    /// production opening always carries one, so this stays test-only.
    #[cfg(test)]
    pub(crate) fn spawn<E: RenewalExchange>(
        &mut self,
        exchange: E,
        interval: Duration,
        limit: usize,
    ) {
        self.spawn_reopenable(exchange, None, interval, limit);
    }

    /// Spawn the renewal loop with a reopener: when etcd stops accepting
    /// the token, the loop re-authenticates and reopens the exchange.
    pub(crate) fn spawn_reopenable<E: RenewalExchange>(
        &mut self,
        exchange: E,
        reopener: Option<Arc<dyn Reopener<E>>>,
        interval: Duration,
        limit: usize,
    ) {
        let Some(wake_tx) = self.core.take_wake() else {
            debug_assert!(false, "the reader is already spawned");
            return;
        };
        let read = keep_alive_loop(
            exchange,
            interval,
            limit,
            Arc::clone(&self.core),
            wake_tx.clone(),
            reopener,
        );
        self.core.spawn_reader(read, wake_tx);
    }

    /// Take the next buffered answer without waiting.
    pub fn try_next(&self) -> KeepAliveNext {
        match self.core.try_pop() {
            Popped::Item(KeepAliveItem::Renewal(response)) => KeepAliveNext::Renewal(response),
            // The core resolves terminal items itself; this arm is an
            // internal invariant.
            Popped::Item(_) => unreachable!("terminal items come back as Ended"),
            Popped::Ended(err) => KeepAliveNext::Ended(err),
            Popped::Pending => KeepAliveNext::Pending,
        }
    }

    /// Wait until the renewal task reports fresh data or terminates.
    pub async fn wait_wake(&self) {
        self.core.wait_wake().await;
    }

    /// Stop the renewal; further [`KeepAliveStream::try_next`] calls
    /// report a clean end. Without renewals the lease expires after its
    /// TTL.
    pub async fn close(&self) {
        self.core.close().await;
    }
}

impl Drop for KeepAliveStream {
    fn drop(&mut self) {
        // Stop the tasks without waiting: nobody can await in `drop`.
        self.core.stop_tasks();
    }
}

/// The watcher as etcd confirmed it: the revision base and the events the
/// confirmation response already carried.
pub(crate) struct Confirmed<S> {
    pub(crate) stream: S,
    pub(crate) base: i64,
    pub(crate) events: Vec<Event>,
}

impl<S> std::fmt::Debug for Confirmed<S> {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Confirmed")
            .field("base", &self.base)
            .field("events", &self.events)
            .finish_non_exhaustive()
    }
}

/// The bound on waiting for the watcher confirmation: an etcd that accepted
/// the stream but never answers it (a wedged server, a silent middlebox)
/// must not hang the `watch` call forever. Generous against real restarts,
/// which take seconds.
pub(crate) const CONFIRM_TIMEOUT: Duration = Duration::from_secs(30);

/// Await the watcher confirmation: the first response with `created` fixes
/// the revision base and hands the stream over. A refusal — including the
/// in-band "created and cancelled" answer etcd sends for a denied watcher —
/// a closed stream or an error before the confirmation is the error of the
/// `watch` call itself: a cancellation maps through the reason it carries
/// (access failures become [`Error::AuthFailed`]), a disconnect shapes into
/// [`Error::Unavailable`], the class of a request to a dead etcd. The whole
/// wait is bounded by [`CONFIRM_TIMEOUT`]: silence past it is an
/// [`Error::Unavailable`], not an endless await.
pub(crate) async fn confirm<S: MessageSource>(
    mut stream: S,
    start_revision: Option<i64>,
) -> Result<Confirmed<S>, Error> {
    tokio::time::timeout(CONFIRM_TIMEOUT, async {
        loop {
            match stream.message().await {
                // Cancellation is checked first: a refusal arrives as one
                // response with both flags set, and `created` would otherwise
                // win and hand back a stream that never delivers anything.
                Ok(Some(response)) if response.canceled() => return Err(creation_error(&response)),
                Ok(Some(response)) if response.created() => {
                    // The base decides the resume point before any event:
                    // watching from a revision, nothing is received through it
                    // yet — not even when the header already reports a higher
                    // store revision (the backlog is still to come); watching
                    // from "now", the header revision is exactly through what
                    // the watcher is current.
                    let header = response.header().map(|h| h.revision()).unwrap_or(0);
                    let base = match start_revision {
                        Some(revision) => revision - 1,
                        None => header,
                    };
                    let events = response.events().iter().map(Event::from).collect();
                    return Ok(Confirmed {
                        stream,
                        base,
                        events,
                    });
                }
                // Responses before the confirmation carry nothing for us.
                Ok(Some(_)) => continue,
                Ok(None) => {
                    return Err(Error::Unavailable(
                        "the watch stream closed before the watcher was confirmed".to_string(),
                    ));
                }
                Err(err) => {
                    let mapped = Error::from(err);
                    return Err(if mapped.is_disconnect() {
                        Error::Unavailable(mapped.to_string())
                    } else {
                        mapped
                    });
                }
            }
        }
    })
    .await
    .unwrap_or_else(|_| {
        Err(Error::Unavailable(format!(
            "the watcher was not confirmed within {}s",
            CONFIRM_TIMEOUT.as_secs()
        )))
    })
}

/// The error of a cancellation response: compaction is its own class, any
/// other reason is a plain cancellation with the text etcd sent.
pub(crate) fn cancel_error(response: &etcd_client::WatchResponse) -> Error {
    let compact_revision = response.compact_revision();
    let mut reason = response.cancel_reason().to_string();
    if reason.is_empty() {
        reason = EMPTY_CANCEL_REASON.to_string();
    }
    if compact_revision > 0 {
        Error::WatchCompacted {
            compact_revision,
            reason,
        }
    } else {
        Error::WatchCancelled { reason }
    }
}

/// The error of a refused watcher creation: etcd reports it not as a status
/// but as one "created and cancelled" response whose reason carries the
/// gRPC code (`rpc error: code = Unauthenticated desc = ...`). Compaction
/// keeps its own class; a parsed code classifies through the common table
/// — an access refusal is an [`Error::AuthFailed`]; a reason without the
/// status shape stays a plain cancellation.
pub(crate) fn creation_error(response: &etcd_client::WatchResponse) -> Error {
    if response.compact_revision() > 0 {
        return cancel_error(response);
    }
    let reason = response.cancel_reason();
    if let Some((code, message)) = parse_status_reason(reason) {
        Error::from_status(tonic::Status::new(code, message))
    } else {
        let reason = if reason.is_empty() {
            EMPTY_CANCEL_REASON.to_string()
        } else {
            reason.to_string()
        };
        Error::WatchCancelled { reason }
    }
}

/// Split a cancellation reason of the form `rpc error: code = <NAME> desc =
/// <message>` into its gRPC code and message; `None` for any other text.
fn parse_status_reason(reason: &str) -> Option<(tonic::Code, String)> {
    let rest = reason.strip_prefix("rpc error: code = ")?;
    let (name, message) = rest.split_once(" desc = ")?;
    let code = match name {
        "OK" => tonic::Code::Ok,
        "Canceled" => tonic::Code::Cancelled,
        "Unknown" => tonic::Code::Unknown,
        "InvalidArgument" => tonic::Code::InvalidArgument,
        "DeadlineExceeded" => tonic::Code::DeadlineExceeded,
        "NotFound" => tonic::Code::NotFound,
        "AlreadyExists" => tonic::Code::AlreadyExists,
        "PermissionDenied" => tonic::Code::PermissionDenied,
        "ResourceExhausted" => tonic::Code::ResourceExhausted,
        "FailedPrecondition" => tonic::Code::FailedPrecondition,
        "Aborted" => tonic::Code::Aborted,
        "OutOfRange" => tonic::Code::OutOfRange,
        "Unimplemented" => tonic::Code::Unimplemented,
        "Internal" => tonic::Code::Internal,
        "Unavailable" => tonic::Code::Unavailable,
        "DataLoss" => tonic::Code::DataLoss,
        "Unauthenticated" => tonic::Code::Unauthenticated,
        _ => return None,
    };
    Some((code, message.to_string()))
}

#[cfg(test)]
mod tests {
    use super::{EventStream, MessageSource, Next};
    use crate::error::Error;
    use etcd_client::proto::{PbEvent, PbKeyValue, PbWatchResponse};
    use std::collections::VecDeque;
    use std::sync::Arc;
    use std::sync::atomic::AtomicBool;
    use std::time::Duration;

    const TIMEOUT: Duration = Duration::from_secs(2);

    /// A response with one put event carrying the given revision.
    fn event(key: &[u8], value: &[u8]) -> etcd_client::WatchResponse {
        event_rev(key, value, 0)
    }

    fn event_rev(key: &[u8], value: &[u8], revision: i64) -> etcd_client::WatchResponse {
        etcd_client::WatchResponse(PbWatchResponse {
            events: vec![PbEvent {
                r#type: 0, // PUT
                kv: Some(PbKeyValue {
                    key: key.to_vec(),
                    value: value.to_vec(),
                    mod_revision: revision,
                    ..Default::default()
                }),
                ..Default::default()
            }],
            ..Default::default()
        })
    }

    fn canceled_response() -> etcd_client::WatchResponse {
        etcd_client::WatchResponse(PbWatchResponse {
            canceled: true,
            ..Default::default()
        })
    }

    fn canceled_response_with(compact_revision: i64, reason: &str) -> etcd_client::WatchResponse {
        etcd_client::WatchResponse(PbWatchResponse {
            canceled: true,
            compact_revision,
            cancel_reason: reason.to_string(),
            ..Default::default()
        })
    }

    /// A source that replays queued messages, then never resolves — like a
    /// live stream waiting for the server.
    struct FakeSource {
        items: VecDeque<Result<Option<etcd_client::WatchResponse>, etcd_client::Error>>,
        panic_on_call: bool,
        dropped: Option<Arc<AtomicBool>>,
    }

    impl FakeSource {
        fn replay(
            items: Vec<Result<Option<etcd_client::WatchResponse>, etcd_client::Error>>,
        ) -> Self {
            Self {
                items: items.into(),
                panic_on_call: false,
                dropped: None,
            }
        }

        fn panicking() -> Self {
            Self {
                items: VecDeque::new(),
                panic_on_call: true,
                dropped: None,
            }
        }

        fn hanging() -> Self {
            Self {
                items: VecDeque::new(),
                panic_on_call: false,
                dropped: None,
            }
        }

        fn with_drop_flag(mut self, flag: Arc<AtomicBool>) -> Self {
            self.dropped = Some(flag);
            self
        }
    }

    impl MessageSource for FakeSource {
        async fn message(
            &mut self,
        ) -> Result<Option<etcd_client::WatchResponse>, etcd_client::Error> {
            if self.panic_on_call {
                panic!("fake reader panic");
            }
            match self.items.pop_front() {
                Some(item) => item,
                None => std::future::pending().await,
            }
        }
    }

    impl Drop for FakeSource {
        fn drop(&mut self) {
            if let Some(flag) = &self.dropped {
                flag.store(true, std::sync::atomic::Ordering::SeqCst);
            }
        }
    }

    /// Consume until a terminal item, with a timeout so a regression
    /// becomes a red test instead of a stuck run. Events are skipped.
    async fn drain_to_terminal(stream: &EventStream) -> Next {
        tokio::time::timeout(TIMEOUT, async {
            loop {
                match stream.try_next() {
                    Next::Event(_) => {}
                    Next::Pending => stream.wait_wake().await,
                    next @ Next::Ended(_) => return next,
                }
            }
        })
        .await
        .expect("the stream did not reach a terminal item in time")
    }

    /// Consume the first event, with a timeout.
    async fn next_event(stream: &EventStream) -> crate::model::Event {
        tokio::time::timeout(TIMEOUT, async {
            loop {
                match stream.try_next() {
                    Next::Event(event) => return event,
                    Next::Pending => stream.wait_wake().await,
                    Next::Ended(_) => panic!("expected an event, got the end of the stream"),
                }
            }
        })
        .await
        .expect("did not receive an event in time")
    }

    /// Spawn with the default buffer over a fake source.
    fn spawn(source: FakeSource) -> EventStream {
        let mut stream = EventStream::new(0);
        stream.spawn(source);
        stream
    }

    #[tokio::test]
    async fn terminal_outcome_repeats_without_waiting() {
        let stream = spawn(FakeSource::replay(vec![Err(
            etcd_client::Error::WatchError("gone".into()),
        )]));
        let first = drain_to_terminal(&stream).await;
        assert!(
            matches!(first, Next::Ended(Some(_))),
            "expected a failed end, got {first:?}"
        );
        // The outcome must stick: every further check repeats it at once.
        // A `Pending` here spins the consumer through the bridge.
        for _ in 0..3 {
            let again = stream.try_next();
            assert!(
                matches!(again, Next::Ended(Some(_))),
                "the terminal outcome did not repeat, got {again:?}"
            );
        }
    }

    #[tokio::test]
    async fn events_arrive_in_order_and_completeness() {
        let source = FakeSource::replay(vec![
            Ok(Some(event(b"a", b"1"))),
            Ok(Some(event(b"b", b"2"))),
            Ok(Some(event(b"c", b"3"))),
        ]);
        let stream = spawn(source);
        // The source hangs once its script is out, like a live stream, so
        // count the events instead of waiting for an end.
        let keys = tokio::time::timeout(TIMEOUT, async {
            let mut keys = Vec::new();
            loop {
                match stream.try_next() {
                    Next::Event(ev) => keys.push(ev.kv.unwrap().key),
                    Next::Pending => stream.wait_wake().await,
                    Next::Ended(_) => unreachable!("the fake source never ends"),
                }
                if keys.len() == 3 {
                    return keys;
                }
            }
        })
        .await
        .expect("did not receive the three events in time");
        assert_eq!(keys, [b"a".to_vec(), b"b".to_vec(), b"c".to_vec()]);
    }

    #[tokio::test]
    async fn a_server_close_interrupts_with_the_resume_point() {
        let source = FakeSource::replay(vec![
            Ok(Some(event_rev(b"a", b"1", 10))),
            Ok(None), // etcd closed the watch stream
        ]);
        let stream = spawn(source);
        let first = next_event(&stream).await;
        assert_eq!(first.kv.as_ref().unwrap().mod_revision, 10);
        let next = drain_to_terminal(&stream).await;
        match next {
            Next::Ended(Some(Error::WatchInterrupted {
                resume_revision, ..
            })) => assert_eq!(resume_revision, 11, "resume after the delivered event"),
            other => panic!("expected an interruption, got {other:?}"),
        }
        // The interruption sticks with the same resume point.
        match stream.try_next() {
            Next::Ended(Some(Error::WatchInterrupted {
                resume_revision, ..
            })) => {
                assert_eq!(resume_revision, 11);
            }
            other => panic!("expected the same interruption, got {other:?}"),
        }
    }

    #[tokio::test]
    async fn an_error_before_the_events_interrupts_from_the_base() {
        // Nothing delivered yet: the resume point is the base plus one.
        let mut stream = EventStream::new(40);
        stream.spawn(FakeSource::replay(vec![Err(
            etcd_client::Error::WatchError("gone".into()),
        )]));
        let next = drain_to_terminal(&stream).await;
        match next {
            Next::Ended(Some(Error::WatchInterrupted {
                resume_revision, ..
            })) => assert_eq!(resume_revision, 41, "resume from the creation base"),
            other => panic!("expected an interruption, got {other:?}"),
        }
    }

    #[tokio::test]
    async fn error_is_delivered_after_the_buffered_events() {
        let source = FakeSource::replay(vec![
            Ok(Some(event_rev(b"a", b"1", 5))),
            Err(etcd_client::Error::WatchError("gone".into())),
        ]);
        let stream = spawn(source);
        // The event buffered before the failure comes out first.
        let first = next_event(&stream).await;
        assert_eq!(first.kv.unwrap().key, b"a".to_vec());
        let next = drain_to_terminal(&stream).await;
        match next {
            Next::Ended(Some(Error::WatchInterrupted {
                resume_revision, ..
            })) => assert_eq!(resume_revision, 6),
            other => panic!("expected an interruption, got {other:?}"),
        }
    }

    #[tokio::test]
    async fn a_non_transport_error_ends_the_stream_as_itself() {
        // An oversized response frame is reported as OUT_OF_RANGE: not a
        // disconnect — a resume would hit the same frame.
        let source = FakeSource::replay(vec![Err(etcd_client::Error::GRpcStatus(
            tonic::Status::new(tonic::Code::OutOfRange, "Received message larger than max"),
        ))]);
        let stream = spawn(source);
        let next = drain_to_terminal(&stream).await;
        match next {
            Next::Ended(Some(Error::RequestRejected { code, .. })) => {
                assert_eq!(code.name(), "OUT_OF_RANGE");
            }
            other => panic!("expected the request error itself, got {other:?}"),
        }
    }

    #[tokio::test]
    async fn reader_panic_terminates_the_consumer() {
        let stream = spawn(FakeSource::panicking());
        let started = std::time::Instant::now();
        let next = drain_to_terminal(&stream).await;
        assert!(
            started.elapsed() < Duration::from_secs(1),
            "supervision took too long: {:?}",
            started.elapsed()
        );
        match next {
            Next::Ended(Some(Error::Internal(message))) => {
                assert!(message.contains("panicked"), "{message}");
            }
            other => panic!("expected an internal failure, got {other:?}"),
        }
    }

    #[tokio::test]
    async fn a_cancellation_without_compaction_is_its_own_outcome() {
        let source = FakeSource::replay(vec![Ok(Some(canceled_response()))]);
        let stream = spawn(source);
        let next = drain_to_terminal(&stream).await;
        match next {
            Next::Ended(Some(Error::WatchCancelled { reason })) => {
                assert!(!reason.is_empty(), "an empty reason gets a substitute");
            }
            other => panic!("expected a cancellation, got {other:?}"),
        }
    }

    #[tokio::test]
    async fn a_compaction_cancellation_carries_the_minimum_revision() {
        let source = FakeSource::replay(vec![
            Ok(Some(event_rev(b"a", b"1", 5))),
            Ok(Some(canceled_response_with(
                30,
                "etcdserver: mvcc: required revision has been compacted",
            ))),
        ]);
        let stream = spawn(source);
        // The buffered event comes out before the cancellation.
        let first = next_event(&stream).await;
        assert_eq!(first.kv.as_ref().unwrap().mod_revision, 5);
        let next = drain_to_terminal(&stream).await;
        match next {
            Next::Ended(Some(Error::WatchCompacted {
                compact_revision,
                reason,
            })) => {
                assert_eq!(compact_revision, 30);
                assert!(reason.contains("compacted"), "{reason}");
            }
            other => panic!("expected a compaction, got {other:?}"),
        }
    }

    #[tokio::test]
    async fn the_delivered_revision_tracks_the_events() {
        let source = FakeSource::replay(vec![
            Ok(Some(event_rev(b"a", b"1", 10))),
            Ok(Some(event_rev(b"b", b"2", 15))),
        ]);
        let mut stream = EventStream::new(7);
        stream.spawn(source);
        tokio::time::timeout(TIMEOUT, async {
            let mut seen = 0;
            loop {
                match stream.try_next() {
                    Next::Event(ev) => {
                        seen += 1;
                        assert!(stream.revision() >= ev.kv.as_ref().unwrap().mod_revision);
                    }
                    Next::Pending => stream.wait_wake().await,
                    Next::Ended(_) => unreachable!("the fake source never ends"),
                }
                if seen == 2 {
                    break;
                }
            }
        })
        .await
        .expect("did not receive both events in time");
        assert_eq!(stream.revision(), 15);
        assert_eq!(stream.resume_revision(), 16);
    }

    #[tokio::test]
    async fn close_stops_the_reader_within_a_second() {
        let mut stream = EventStream::new(0);
        stream.spawn(FakeSource::hanging());
        let started = std::time::Instant::now();
        stream.close().await;
        assert!(
            started.elapsed() < Duration::from_secs(1),
            "close took too long: {:?}",
            started.elapsed()
        );
        assert!(matches!(stream.try_next(), Next::Ended(None)));
    }

    #[tokio::test(start_paused = true)]
    async fn close_wakes_a_consumer_waiting_for_wake() {
        // A consumer parked in `wait_wake` must not hang when the stream is
        // closed: the aborted tasks drop the last wake senders.
        let mut stream = EventStream::new(0);
        stream.spawn(FakeSource::hanging());
        tokio::select! {
            _ = stream.wait_wake() => {}
            _ = stream.close() => {
                // The close finished first; the aborted reader drops its
                // sender and the parked waiter must be released right away.
                tokio::time::timeout(TIMEOUT, stream.wait_wake())
                    .await
                    .expect("close did not wake the parked waiter");
            }
            _ = tokio::time::sleep(Duration::from_secs(5)) => {
                panic!("neither the wake-up nor the close arrived in time");
            }
        }
    }

    #[tokio::test]
    async fn drop_stops_the_reader_task() {
        let flag = Arc::new(AtomicBool::new(false));
        let mut stream = EventStream::new(0);
        stream.spawn(FakeSource::hanging().with_drop_flag(Arc::clone(&flag)));
        drop(stream);
        // Give the runtime a chance to drop the aborted task's future.
        tokio::task::yield_now().await;
        tokio::time::sleep(Duration::from_millis(50)).await;
        assert!(
            flag.load(std::sync::atomic::Ordering::SeqCst),
            "the reader source was not dropped"
        );
    }

    #[tokio::test]
    async fn buffer_applies_back_pressure_and_resumes() {
        // More events than the tiny limit allows: the third must wait.
        let items: Vec<_> = (0..3)
            .map(|i| Ok(Some(event(format!("k{i}").as_bytes(), b"v"))))
            .collect();
        let source = FakeSource::replay(items);
        let mut stream = EventStream::with_limit(0, 2);
        stream.spawn(source);
        // Two events buffered, the third held by the semaphore.
        tokio::time::sleep(Duration::from_millis(50)).await;
        assert_eq!(stream.buffered_len(), 2);
        // Consuming one releases a permit; the reader delivers the rest.
        // The consumer pops whenever the buffer holds data, so count like
        // the real consumer does instead of counting wake-up tokens.
        assert!(matches!(stream.try_next(), Next::Event(_)));
        let count = tokio::time::timeout(TIMEOUT, async {
            let mut count = 1;
            loop {
                match stream.try_next() {
                    Next::Event(_) => count += 1,
                    Next::Pending => stream.wait_wake().await,
                    Next::Ended(_) => unreachable!("the fake source never ends"),
                }
                if count == 3 {
                    return count;
                }
            }
        })
        .await
        .expect("the reader did not resume in time");
        assert_eq!(count, 3);
    }

    #[tokio::test]
    async fn permits_flow_until_the_last_event() {
        // Without permits returning to the reader, it would stall at the
        // buffer limit and the last event would never arrive.
        let total = 50usize;
        let items: Vec<_> = (0..total)
            .map(|i| Ok(Some(event(format!("k{i}").as_bytes(), b"v"))))
            .collect();
        let source = FakeSource::replay(items);
        let mut stream = EventStream::with_limit(0, 4);
        stream.spawn(source);
        let count = tokio::time::timeout(TIMEOUT, async {
            let mut count = 0;
            loop {
                match stream.try_next() {
                    Next::Event(_) => count += 1,
                    Next::Pending => stream.wait_wake().await,
                    Next::Ended(_) => unreachable!("the fake source never ends"),
                }
                if count == total {
                    return count;
                }
            }
        })
        .await
        .expect("did not consume every event in time");
        assert_eq!(count, total);
    }

    mod confirm_tests {
        use super::super::{MessageSource, confirm};
        use crate::error::Error;
        use etcd_client::WatchResponse;
        use etcd_client::proto::PbWatchResponse;
        use std::collections::VecDeque;

        /// A source over a fixed script, for the confirmation tests.
        struct ScriptSource {
            items: VecDeque<Result<Option<WatchResponse>, etcd_client::Error>>,
        }

        impl MessageSource for ScriptSource {
            async fn message(&mut self) -> Result<Option<WatchResponse>, etcd_client::Error> {
                self.items.pop_front().expect("the script ran out")
            }
        }

        fn created(header_revision: i64) -> Result<Option<WatchResponse>, etcd_client::Error> {
            Ok(Some(WatchResponse(PbWatchResponse {
                created: true,
                header: Some(etcd_client::proto::PbResponseHeader {
                    revision: header_revision,
                    ..Default::default()
                }),
                ..Default::default()
            })))
        }

        #[tokio::test]
        async fn created_fixes_the_base_from_the_header() {
            let confirmed = confirm(
                ScriptSource {
                    items: VecDeque::from([created(100)]),
                },
                None,
            )
            .await
            .expect("the confirmation must succeed");
            assert_eq!(confirmed.base, 100);
        }

        #[tokio::test]
        async fn a_start_revision_bases_below_the_header() {
            // Watching from 90: the base is 89 even though the header says
            // 100 — the backlog from 90 is still to come.
            let confirmed = confirm(
                ScriptSource {
                    items: VecDeque::from([created(100)]),
                },
                Some(90),
            )
            .await
            .expect("the confirmation must succeed");
            assert_eq!(confirmed.base, 89);
        }

        #[tokio::test]
        async fn a_start_revision_bases_above_the_header() {
            // The header cannot be behind the requested start on a healthy
            // server; the start revision decides the base either way.
            let confirmed = confirm(
                ScriptSource {
                    items: VecDeque::from([created(5)]),
                },
                Some(90),
            )
            .await
            .expect("the confirmation must succeed");
            assert_eq!(confirmed.base, 89);
        }

        #[tokio::test]
        async fn compaction_at_creation_fails_the_call() {
            let err = confirm(
                ScriptSource {
                    items: VecDeque::from([Ok(Some(WatchResponse(PbWatchResponse {
                        canceled: true,
                        compact_revision: 30,
                        cancel_reason: "etcdserver: mvcc: required revision has been compacted"
                            .to_string(),
                        ..Default::default()
                    })))]),
                },
                None,
            )
            .await
            .expect_err("a compacted watch must fail");
            match err {
                Error::WatchCompacted {
                    compact_revision, ..
                } => assert_eq!(compact_revision, 30),
                other => panic!("expected a compaction error, got {other:?}"),
            }
        }

        #[tokio::test]
        async fn a_created_and_cancelled_answer_is_a_refusal() {
            // Regression: etcd refuses the watcher with ONE response carrying
            // both flags — `created` checked first used to win and hand back
            // a stream that never delivers anything.
            let err = confirm(
                ScriptSource {
                    items: VecDeque::from([Ok(Some(WatchResponse(PbWatchResponse {
                        created: true,
                        canceled: true,
                        watch_id: -1,
                        cancel_reason:
                            "rpc error: code = Unauthenticated desc = etcdserver: invalid auth token"
                                .to_string(),
                        ..Default::default()
                    })))]),
                },
                None,
            )
            .await
            .expect_err("a refused watch must fail");
            // A stale token is renewable: the caller re-authenticates.
            assert!(crate::error::is_stale_token(&err));
            match err {
                Error::AuthFailed { code, message } => {
                    assert_eq!(code.name(), "UNAUTHENTICATED");
                    assert_eq!(message, "etcdserver: invalid auth token");
                }
                other => panic!("expected an auth failure, got {other:?}"),
            }
        }

        #[tokio::test]
        async fn a_permission_refusal_carries_the_server_code_and_text() {
            let err = confirm(
                ScriptSource {
                    items: VecDeque::from([Ok(Some(WatchResponse(PbWatchResponse {
                        created: true,
                        canceled: true,
                        watch_id: -1,
                        cancel_reason:
                            "rpc error: code = PermissionDenied desc = etcdserver: permission denied"
                                .to_string(),
                        ..Default::default()
                    })))]),
                },
                None,
            )
            .await
            .expect_err("a denied watch must fail");
            assert!(!crate::error::is_stale_token(&err));
            match err {
                Error::AuthFailed { code, message } => {
                    assert_eq!(code.name(), "PERMISSION_DENIED");
                    assert_eq!(message, "etcdserver: permission denied");
                }
                other => panic!("expected an auth failure, got {other:?}"),
            }
        }

        #[tokio::test]
        async fn a_refusal_without_a_status_shape_stays_a_cancellation() {
            let err = confirm(
                ScriptSource {
                    items: VecDeque::from([Ok(Some(WatchResponse(PbWatchResponse {
                        canceled: true,
                        cancel_reason: "something odd happened".to_string(),
                        ..Default::default()
                    })))]),
                },
                None,
            )
            .await
            .expect_err("a cancelled watch must fail");
            match err {
                Error::WatchCancelled { reason } => {
                    assert_eq!(reason, "something odd happened")
                }
                other => panic!("expected a cancellation, got {other:?}"),
            }
            // An empty reason gets the explanatory placeholder.
            let err = confirm(
                ScriptSource {
                    items: VecDeque::from([Ok(Some(WatchResponse(PbWatchResponse {
                        canceled: true,
                        ..Default::default()
                    })))]),
                },
                None,
            )
            .await
            .expect_err("a cancelled watch must fail");
            match err {
                Error::WatchCancelled { reason } => {
                    assert_eq!(reason, "etcd cancelled the watcher without a reason")
                }
                other => panic!("expected a cancellation, got {other:?}"),
            }
        }

        #[tokio::test]
        async fn a_disconnect_before_confirmation_is_unavailable() {
            // The h2 read error arrives as UNKNOWN, but the watcher is not
            // confirmed yet: the call is a plain network failure.
            let err = confirm(
                ScriptSource {
                    items: VecDeque::from([Err(etcd_client::Error::GRpcStatus(
                        tonic::Status::new(
                            tonic::Code::Unknown,
                            "h2 protocol error: error reading a body from connection",
                        ),
                    ))]),
                },
                None,
            )
            .await
            .expect_err("a closed connection must fail");
            assert!(matches!(err, Error::Unavailable(_)), "got {err:?}");
        }

        #[tokio::test]
        async fn a_non_transport_error_before_confirmation_stays_itself() {
            let err = confirm(
                ScriptSource {
                    items: VecDeque::from([Err(etcd_client::Error::GRpcStatus(
                        tonic::Status::new(tonic::Code::PermissionDenied, "no"),
                    ))]),
                },
                None,
            )
            .await
            .expect_err("a denied watch must fail");
            assert!(matches!(err, Error::AuthFailed { .. }), "got {err:?}");
        }

        #[tokio::test]
        async fn a_stream_closed_before_confirmation_is_unavailable() {
            let err = confirm(
                ScriptSource {
                    items: VecDeque::from([Ok(None)]),
                },
                None,
            )
            .await
            .expect_err("a closed stream must fail");
            assert!(matches!(err, Error::Unavailable(_)), "got {err:?}");
        }
    }

    mod keep_alive_tests {
        use super::super::{KeepAliveNext, KeepAliveStream, RenewalExchange, Reopener};
        use crate::error::Error;
        use crate::model::LeaseKeepAliveResponse;
        use etcd_client::proto::PbLeaseKeepAliveResponse;
        use std::collections::VecDeque;
        use std::sync::Arc;
        use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
        use std::time::Duration;

        const TIMEOUT: Duration = Duration::from_secs(2);
        const INTERVAL: Duration = Duration::from_secs(1);
        const LIMIT: usize = 16;

        /// A renewal answer with the given TTL, as etcd sends it.
        fn renewal(id: i64, ttl: i64) -> etcd_client::LeaseKeepAliveResponse {
            etcd_client::LeaseKeepAliveResponse(PbLeaseKeepAliveResponse {
                id,
                ttl,
                ..Default::default()
            })
        }

        /// One scripted answer of the fake exchange.
        enum Answer {
            Ok(etcd_client::LeaseKeepAliveResponse),
            Err(etcd_client::Error),
            None,
        }

        /// An exchange over a script: every renewal is counted, answers
        /// replay in order, and after the script the exchange hangs like a
        /// live stream. `fail_renew` makes the send fail once, `panic_on_next`
        /// makes the next read panic.
        struct FakeExchange {
            script: VecDeque<Answer>,
            renewals: Arc<AtomicUsize>,
            fail_renew: bool,
            panic_on_next: bool,
            dropped: Option<Arc<AtomicBool>>,
        }

        impl FakeExchange {
            fn answers(count: usize, ttl: i64, renewals: Arc<AtomicUsize>) -> Self {
                Self {
                    script: (0..count).map(|_| Answer::Ok(renewal(42, ttl))).collect(),
                    renewals,
                    fail_renew: false,
                    panic_on_next: false,
                    dropped: None,
                }
            }

            fn script(answers: Vec<Answer>) -> Self {
                Self {
                    script: answers.into(),
                    renewals: Arc::new(AtomicUsize::new(0)),
                    fail_renew: false,
                    panic_on_next: false,
                    dropped: None,
                }
            }

            fn hanging() -> Self {
                Self::script(Vec::new())
            }

            fn renew_fails(mut self) -> Self {
                self.fail_renew = true;
                self
            }
            fn with_script(mut self, answers: Vec<Answer>) -> Self {
                self.script = answers.into();
                self
            }

            fn panicking(mut self) -> Self {
                self.panic_on_next = true;
                self
            }

            fn with_drop_flag(mut self, flag: Arc<AtomicBool>) -> Self {
                self.dropped = Some(flag);
                self
            }
        }

        impl RenewalExchange for FakeExchange {
            async fn renew(&mut self) -> Result<(), etcd_client::Error> {
                if self.fail_renew {
                    return Err(etcd_client::Error::LeaseKeepAliveError(
                        "stream gone".into(),
                    ));
                }
                self.renewals.fetch_add(1, Ordering::SeqCst);
                Ok(())
            }

            async fn next_response(
                &mut self,
            ) -> Result<Option<etcd_client::LeaseKeepAliveResponse>, etcd_client::Error>
            {
                if self.panic_on_next {
                    panic!("fake exchange panic");
                }
                match self.script.pop_front() {
                    Some(Answer::Ok(response)) => Ok(Some(response)),
                    Some(Answer::Err(err)) => Err(err),
                    Some(Answer::None) => Ok(None),
                    None => std::future::pending().await,
                }
            }
        }

        impl Drop for FakeExchange {
            fn drop(&mut self) {
                if let Some(flag) = &self.dropped {
                    flag.store(true, Ordering::SeqCst);
                }
            }
        }

        /// A fake exchange whose send side fails (a broken gRPC call).
        fn renew_fails() -> FakeExchange {
            FakeExchange::hanging().renew_fails()
        }

        fn stale_read() -> Answer {
            Answer::Err(etcd_client::Error::GRpcStatus(tonic::Status::new(
                tonic::Code::Unauthenticated,
                "etcdserver: invalid auth token",
            )))
        }

        fn denied_read() -> Answer {
            Answer::Err(etcd_client::Error::GRpcStatus(tonic::Status::new(
                tonic::Code::PermissionDenied,
                "etcdserver: permission denied",
            )))
        }

        fn cut_read() -> Answer {
            Answer::Err(etcd_client::Error::IoError(std::io::Error::new(
                std::io::ErrorKind::ConnectionRefused,
                "gone",
            )))
        }

        /// A reopener over a script: one entry per `recover` call, the
        /// original error when the script runs out (a closed client).
        struct FakeReopener {
            script: std::sync::Mutex<VecDeque<Result<FakeExchange, Error>>>,
            calls: std::sync::Arc<std::sync::atomic::AtomicUsize>,
        }

        impl FakeReopener {
            fn scripted(
                entries: Vec<Result<FakeExchange, Error>>,
            ) -> (Self, std::sync::Arc<std::sync::atomic::AtomicUsize>) {
                let calls = std::sync::Arc::new(std::sync::atomic::AtomicUsize::new(0));
                (
                    Self {
                        script: std::sync::Mutex::new(entries.into()),
                        calls: std::sync::Arc::clone(&calls),
                    },
                    calls,
                )
            }

            fn reopening_with(
                answers: Vec<Answer>,
            ) -> (Self, std::sync::Arc<std::sync::atomic::AtomicUsize>) {
                Self::scripted(vec![Ok(FakeExchange::script(answers))])
            }

            fn counting() -> (Self, std::sync::Arc<std::sync::atomic::AtomicUsize>) {
                Self::scripted(Vec::new())
            }
        }

        impl Reopener<FakeExchange> for FakeReopener {
            fn recover(
                &self,
                original: Error,
            ) -> std::pin::Pin<
                Box<dyn std::future::Future<Output = Result<FakeExchange, Error>> + Send + '_>,
            > {
                Box::pin(async move {
                    self.calls.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
                    match self.script.lock().unwrap().pop_front() {
                        Some(Ok(exchange)) => Ok(exchange),
                        Some(Err(err)) => Err(err),
                        None => Err(original),
                    }
                })
            }
        }

        fn spawn_reopenable(
            exchange: FakeExchange,
            reopener: std::sync::Arc<dyn Reopener<FakeExchange>>,
        ) -> KeepAliveStream {
            // A short schedule: the reopen scenarios need several ticks
            // inside the shared 2-second drain timeout.
            let mut stream = KeepAliveStream::new(42);
            stream.spawn_reopenable(exchange, Some(reopener), Duration::from_millis(100), LIMIT);
            stream
        }

        #[tokio::test(start_paused = true)]
        async fn a_stale_token_reopens_and_renewals_go_on() {
            // The first read fails with an expired token; the reopener
            // hands a fresh exchange whose renewals keep coming.
            let (reopener, calls) = FakeReopener::reopening_with(vec![
                Answer::Ok(renewal(42, 60)),
                Answer::Ok(renewal(42, 60)),
            ]);
            let stream = spawn_reopenable(
                FakeExchange::script(vec![stale_read()]),
                std::sync::Arc::new(reopener),
            );
            let seen = tokio::time::timeout(TIMEOUT, async {
                let mut seen = Vec::new();
                loop {
                    match stream.try_next() {
                        KeepAliveNext::Renewal(response) => {
                            seen.push(response.ttl);
                            if seen.len() == 2 {
                                break seen;
                            }
                        }
                        KeepAliveNext::Pending => stream.wait_wake().await,
                        KeepAliveNext::Ended(err) => {
                            panic!("the stream must keep going after a reopen, got {err:?}")
                        }
                    }
                }
            })
            .await
            .expect("the stream did not renew in time");
            assert_eq!(seen, vec![60, 60], "the fresh renewals must arrive");
            assert_eq!(calls.load(std::sync::atomic::Ordering::SeqCst), 1);
            stream.close().await;
        }

        #[tokio::test(start_paused = true)]
        async fn a_stale_token_twice_ends_with_the_auth_failure() {
            // The reopened exchange fails stale again; the reopener script
            // is out, so the original (second) failure ends the stream —
            // what a closed client sees, too.
            let (reopener, calls) =
                FakeReopener::scripted(vec![Ok(FakeExchange::script(vec![stale_read()]))]);
            let stream = spawn_reopenable(
                FakeExchange::script(vec![stale_read()]),
                std::sync::Arc::new(reopener),
            );
            let next = drain_to_terminal(&stream).await;
            match next {
                KeepAliveNext::Ended(Some(Error::AuthFailed { code, .. })) => {
                    assert_eq!(code.name(), "UNAUTHENTICATED");
                }
                other => panic!("expected the stale auth failure, got {other:?}"),
            }
            assert_eq!(calls.load(std::sync::atomic::Ordering::SeqCst), 2);
        }

        #[tokio::test(start_paused = true)]
        async fn a_failed_reauthentication_ends_with_its_error() {
            // The stored password no longer works: Authenticate fails, and
            // that failure is the terminal one.
            let (reopener, calls) = FakeReopener::scripted(vec![Err(Error::AuthFailed {
                code: crate::error::Code::InvalidArgument,
                message: "etcdserver: authentication failed, invalid user ID or password".into(),
            })]);
            let stream = spawn_reopenable(
                FakeExchange::script(vec![stale_read()]),
                std::sync::Arc::new(reopener),
            );
            let next = drain_to_terminal(&stream).await;
            match next {
                KeepAliveNext::Ended(Some(Error::AuthFailed { code, message })) => {
                    assert_eq!(code.name(), "INVALID_ARGUMENT");
                    assert!(message.contains("authentication failed"));
                }
                other => panic!("expected the reauthentication failure, got {other:?}"),
            }
            assert_eq!(calls.load(std::sync::atomic::Ordering::SeqCst), 1);
        }

        #[tokio::test(start_paused = true)]
        async fn a_lease_gone_during_reopen_ends_with_lease_expired() {
            let (reopener, _) = FakeReopener::scripted(vec![Err(Error::LeaseExpired {
                message: "etcd reports the lease 42 as gone".into(),
            })]);
            let stream = spawn_reopenable(
                FakeExchange::script(vec![stale_read()]),
                std::sync::Arc::new(reopener),
            );
            let next = drain_to_terminal(&stream).await;
            assert!(
                matches!(next, KeepAliveNext::Ended(Some(Error::LeaseExpired { .. }))),
                "got {next:?}"
            );
        }

        #[tokio::test(start_paused = true)]
        async fn a_permission_denial_ends_without_reopening() {
            let (reopener, calls) = FakeReopener::counting();
            let stream = spawn_reopenable(
                FakeExchange::script(vec![denied_read()]),
                std::sync::Arc::new(reopener),
            );
            let next = drain_to_terminal(&stream).await;
            match next {
                KeepAliveNext::Ended(Some(Error::AuthFailed { code, .. })) => {
                    assert_eq!(code.name(), "PERMISSION_DENIED");
                }
                other => panic!("expected the denial, got {other:?}"),
            }
            assert_eq!(calls.load(std::sync::atomic::Ordering::SeqCst), 0);
        }

        #[tokio::test(start_paused = true)]
        async fn a_cut_ends_with_unavailable_without_reopening() {
            let (reopener, calls) = FakeReopener::counting();
            let stream = spawn_reopenable(
                FakeExchange::script(vec![cut_read()]),
                std::sync::Arc::new(reopener),
            );
            let next = drain_to_terminal(&stream).await;
            assert!(
                matches!(next, KeepAliveNext::Ended(Some(Error::Unavailable(_)))),
                "got {next:?}"
            );
            assert_eq!(calls.load(std::sync::atomic::Ordering::SeqCst), 0);
        }

        #[tokio::test(start_paused = true)]
        async fn a_failed_send_with_a_stale_status_reopens() {
            // The send fails; the final status of the rejected stream is
            // still pending on the read side and is stale — recover.
            let (reopener, calls) = FakeReopener::reopening_with(vec![Answer::Ok(renewal(42, 60))]);
            let stream = spawn_reopenable(
                renew_fails().with_script(vec![stale_read()]),
                std::sync::Arc::new(reopener),
            );
            tokio::time::timeout(TIMEOUT, async {
                loop {
                    match stream.try_next() {
                        KeepAliveNext::Renewal(_) => return,
                        KeepAliveNext::Pending => stream.wait_wake().await,
                        KeepAliveNext::Ended(err) => {
                            panic!("the stream must recover, got {err:?}")
                        }
                    }
                }
            })
            .await
            .expect("the stream did not renew in time");
            assert_eq!(calls.load(std::sync::atomic::Ordering::SeqCst), 1);
            stream.close().await;
        }

        #[tokio::test(start_paused = true)]
        async fn a_failed_send_with_a_transport_status_ends_with_unavailable() {
            // The final status of a hard cut is the transport's own h2
            // error: still a break, never leaked as a bare server failure.
            let (reopener, calls) = FakeReopener::counting();
            let stream = spawn_reopenable(
                renew_fails().with_script(vec![Answer::Err(etcd_client::Error::GRpcStatus(
                    tonic::Status::new(
                        tonic::Code::Unknown,
                        "h2 protocol error: error reading a body from connection",
                    ),
                ))]),
                std::sync::Arc::new(reopener),
            );
            let next = drain_to_terminal(&stream).await;
            assert!(
                matches!(next, KeepAliveNext::Ended(Some(Error::Unavailable(_)))),
                "got {next:?}"
            );
            assert_eq!(calls.load(std::sync::atomic::Ordering::SeqCst), 0);
        }

        #[tokio::test(start_paused = true)]
        async fn a_failed_send_without_a_final_status_ends_with_unavailable() {
            let (reopener, calls) = FakeReopener::counting();
            let stream = spawn_reopenable(
                renew_fails().with_script(vec![Answer::None]),
                std::sync::Arc::new(reopener),
            );
            let next = drain_to_terminal(&stream).await;
            assert!(
                matches!(next, KeepAliveNext::Ended(Some(Error::Unavailable(_)))),
                "got {next:?}"
            );
            assert_eq!(calls.load(std::sync::atomic::Ordering::SeqCst), 0);
        }

        #[tokio::test(start_paused = true)]
        async fn closing_during_a_reopen_stops_the_tasks() {
            // The reopener is slow; close() must abort the loop and make
            // the reads report a clean end.
            struct SlowReopener;
            impl Reopener<FakeExchange> for SlowReopener {
                fn recover(
                    &self,
                    _original: Error,
                ) -> std::pin::Pin<
                    Box<dyn std::future::Future<Output = Result<FakeExchange, Error>> + Send + '_>,
                > {
                    Box::pin(async {
                        tokio::time::sleep(Duration::from_secs(30)).await;
                        unreachable!("the slow reopener must be aborted")
                    })
                }
            }
            let stream = spawn_reopenable(
                FakeExchange::script(vec![stale_read()]),
                std::sync::Arc::new(SlowReopener),
            );
            // Let the loop reach the stale read and enter the reopener.
            tokio::time::sleep(Duration::from_secs(2)).await;
            stream.close().await;
            assert!(matches!(
                stream.try_next(),
                KeepAliveNext::Ended(None) | KeepAliveNext::Ended(Some(Error::ClientClosed))
            ));
            assert!(matches!(stream.try_next(), KeepAliveNext::Ended(_)));
        }

        fn spawn(exchange: FakeExchange) -> KeepAliveStream {
            let mut stream = KeepAliveStream::new(42);
            stream.spawn(exchange, INTERVAL, LIMIT);
            stream
        }

        /// Consume the next renewal, with a timeout.
        async fn next_renewal(stream: &KeepAliveStream) -> LeaseKeepAliveResponse {
            tokio::time::timeout(TIMEOUT, async {
                loop {
                    match stream.try_next() {
                        KeepAliveNext::Renewal(response) => return response,
                        KeepAliveNext::Pending => stream.wait_wake().await,
                        KeepAliveNext::Ended(_) => {
                            panic!("expected a renewal, got the end of the stream")
                        }
                    }
                }
            })
            .await
            .expect("did not receive a renewal in time")
        }

        /// Consume until a terminal item, with a timeout.
        async fn drain_to_terminal(stream: &KeepAliveStream) -> KeepAliveNext {
            tokio::time::timeout(TIMEOUT, async {
                loop {
                    match stream.try_next() {
                        KeepAliveNext::Renewal(_) => {}
                        KeepAliveNext::Pending => stream.wait_wake().await,
                        next @ KeepAliveNext::Ended(_) => return next,
                    }
                }
            })
            .await
            .expect("the stream did not reach a terminal item in time")
        }

        #[tokio::test(start_paused = true)]
        async fn renewals_follow_the_interval_and_answer_each_one() {
            let renewals = Arc::new(AtomicUsize::new(0));
            let stream = spawn(FakeExchange::answers(4, 60, Arc::clone(&renewals)));
            assert_eq!(stream.id(), 42);
            for _ in 0..4 {
                let answer = next_renewal(&stream).await;
                assert_eq!(answer.id, 42);
                assert_eq!(answer.ttl, 60);
            }
            assert_eq!(renewals.load(Ordering::SeqCst), 4, "one renewal per answer");
        }

        #[tokio::test(start_paused = true)]
        async fn a_zero_ttl_ends_the_stream_with_lease_expired() {
            let stream = spawn(FakeExchange::script(vec![Answer::Ok(renewal(42, 0))]));
            let next = drain_to_terminal(&stream).await;
            match next {
                KeepAliveNext::Ended(Some(Error::LeaseExpired { message })) => {
                    assert!(message.contains("42"), "{message}");
                }
                other => panic!("expected a lease expiry, got {other:?}"),
            }
            // The outcome sticks like any terminal one.
            assert!(matches!(
                stream.try_next(),
                KeepAliveNext::Ended(Some(Error::LeaseExpired { .. }))
            ));
        }

        #[tokio::test(start_paused = true)]
        async fn a_server_close_is_a_break_not_an_expiry() {
            let stream = spawn(FakeExchange::script(vec![Answer::None]));
            let next = drain_to_terminal(&stream).await;
            assert!(
                matches!(next, KeepAliveNext::Ended(Some(Error::Unavailable(_)))),
                "got {next:?}"
            );
        }

        #[tokio::test(start_paused = true)]
        async fn a_transport_error_is_unavailable_and_other_errors_stay_themselves() {
            let stream = spawn(FakeExchange::script(vec![Answer::Err(
                etcd_client::Error::GRpcStatus(tonic::Status::new(
                    tonic::Code::Unknown,
                    "h2 protocol error: error reading a body from connection",
                )),
            )]));
            let next = drain_to_terminal(&stream).await;
            assert!(
                matches!(next, KeepAliveNext::Ended(Some(Error::Unavailable(_)))),
                "got {next:?}"
            );

            // An oversized frame: etcd answered with a rejection — not a
            // disconnect, a resume would hit the same frame.
            let stream = spawn(FakeExchange::script(vec![Answer::Err(
                etcd_client::Error::GRpcStatus(tonic::Status::new(
                    tonic::Code::OutOfRange,
                    "Received message larger than max",
                )),
            )]));
            let next = drain_to_terminal(&stream).await;
            match next {
                KeepAliveNext::Ended(Some(Error::RequestRejected { code, .. })) => {
                    assert_eq!(code.name(), "OUT_OF_RANGE");
                }
                other => panic!("expected the request error itself, got {other:?}"),
            }
        }

        #[tokio::test(start_paused = true)]
        async fn a_failed_renew_ends_the_stream_with_unavailable() {
            // The send fails when the gRPC call itself has ended — a cut,
            // not a clean end: the deliberate stops abort this task before
            // any send.
            let stream = spawn(FakeExchange::hanging().renew_fails());
            let next = drain_to_terminal(&stream).await;
            assert!(
                matches!(next, KeepAliveNext::Ended(Some(Error::Unavailable(_)))),
                "got {next:?}"
            );
        }

        #[tokio::test(start_paused = true)]
        async fn a_reader_panic_is_supervised() {
            let stream = spawn(FakeExchange::hanging().panicking());
            let next = drain_to_terminal(&stream).await;
            match next {
                KeepAliveNext::Ended(Some(Error::Internal(message))) => {
                    assert!(message.contains("panicked"), "{message}");
                }
                other => panic!("expected an internal failure, got {other:?}"),
            }
        }

        #[tokio::test]
        async fn close_stops_the_renewals_and_repeats_the_end() {
            let stream = spawn(FakeExchange::hanging());
            let started = std::time::Instant::now();
            stream.close().await;
            assert!(
                started.elapsed() < Duration::from_secs(1),
                "close took too long: {:?}",
                started.elapsed()
            );
            assert!(matches!(stream.try_next(), KeepAliveNext::Ended(None)));
            assert!(matches!(stream.try_next(), KeepAliveNext::Ended(None)));
        }

        #[tokio::test]
        async fn drop_stops_the_renewal_task() {
            let flag = Arc::new(AtomicBool::new(false));
            let mut stream = KeepAliveStream::new(42);
            stream.spawn(
                FakeExchange::hanging().with_drop_flag(Arc::clone(&flag)),
                INTERVAL,
                LIMIT,
            );
            drop(stream);
            tokio::task::yield_now().await;
            tokio::time::sleep(Duration::from_millis(50)).await;
            assert!(
                flag.load(Ordering::SeqCst),
                "the renewal exchange was not dropped"
            );
        }

        #[test]
        fn unread_answers_are_evicted_oldest_first_and_terminals_survive() {
            // The buffered item, as the renewal loop builds it: converted
            // into the model type.
            fn item(ttl: i64) -> super::super::KeepAliveItem {
                super::super::KeepAliveItem::Renewal(LeaseKeepAliveResponse::from(renewal(42, ttl)))
            }
            // Directly on the shared core: no runtime involved.
            let core = Arc::new(super::super::StreamCore::new());
            for ttl in 0..5i64 {
                core.push_evicting(item(ttl), 3);
            }
            // The two oldest answers were evicted: the buffer holds 2, 3, 4.
            for expected in [2, 3, 4] {
                match core.try_pop() {
                    super::super::Popped::Item(super::super::KeepAliveItem::Renewal(response)) => {
                        assert_eq!(response.ttl, expected);
                    }
                    other => panic!("expected a renewal, got {other:?}"),
                }
            }
            assert!(matches!(core.try_pop(), super::super::Popped::Pending));
            // A terminal item is never evicted and never displaced.
            core.push(super::super::KeepAliveItem::Failed(Error::Unavailable(
                "x".into(),
            )));
            for ttl in [9, 10, 11] {
                core.push_evicting(item(ttl), 3);
            }
            match core.try_pop() {
                super::super::Popped::Ended(Some(Error::Unavailable(_))) => {}
                other => panic!("the terminal item was lost, got {other:?}"),
            }
            // The live items pushed after the terminal come out next.
            for expected in [10, 11] {
                match core.try_pop() {
                    super::super::Popped::Item(super::super::KeepAliveItem::Renewal(response)) => {
                        assert_eq!(response.ttl, expected);
                    }
                    other => panic!("expected a renewal, got {other:?}"),
                }
            }
            // The recorded outcome sticks from here on, as on any stream.
            assert!(matches!(
                core.try_pop(),
                super::super::Popped::Ended(Some(Error::Unavailable(_)))
            ));
        }
    }

    /// A peer that accepts the connection and never answers must not hang
    /// the `watch` call: the confirmation deadline ends it with an
    /// `Unavailable` inside its window. A long test by design — it waits
    /// out the real [`super::CONFIRM_TIMEOUT`].
    #[tokio::test]
    async fn a_silent_peer_bounds_the_watch_call() {
        use crate::client::Client;
        use crate::watch::WatchOptions;
        use std::time::Instant;

        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        // Accept every connection and hold it open, answering nothing.
        tokio::spawn(async move {
            while let Ok((mut socket, _)) = listener.accept().await {
                tokio::spawn(async move {
                    use tokio::io::AsyncReadExt;
                    let mut buf = [0u8; 64];
                    while socket.read(&mut buf).await.unwrap_or(0) > 0 {}
                });
            }
        });

        let endpoint = format!("http://{addr}");
        let endpoints = [endpoint.as_str()];
        let client = Client::connect(&endpoints, None, None).await.unwrap();
        let started = Instant::now();
        let outcome = client.watch(b"k".to_vec(), WatchOptions::default()).await;
        let elapsed = started.elapsed();
        let err = match outcome {
            Err(err) => err,
            Ok(_) => panic!("the silent peer was supposed to end the watch call"),
        };

        assert!(
            matches!(err, Error::Unavailable(_)),
            "expected an Unavailable, got {err:?}"
        );
        // The deadline must actually be waited out, not skipped, and the
        // call must come back inside its window (CI runners get slack).
        assert!(
            elapsed >= super::CONFIRM_TIMEOUT,
            "returned early: {elapsed:?}"
        );
        assert!(
            elapsed < super::CONFIRM_TIMEOUT + Duration::from_secs(5),
            "over the window: {elapsed:?}"
        );
    }
}
