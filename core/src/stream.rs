//! The event stream: a reader task that never touches Python, a bounded
//! buffer, and supervision that guarantees the consumer always terminates.
//!
//! The reader polls the client's watch stream, converts responses into
//! model events and appends them to the buffer, releasing one wake-up token
//! per batch, and keeps `delivered_through` — the highest revision through
//! which the stream received every matching change. The consumer pops the
//! buffer synchronously and, when it is empty, awaits the token. A
//! supervisor watches the reader: whatever way the reader ends — clean end,
//! error, or panic — exactly one terminal item lands in the buffer, so the
//! consumer never waits forever. The terminal outcome also sticks in the
//! shared state: once the stream is over, every further check repeats the
//! same outcome instead of reporting an empty buffer.

use std::collections::VecDeque;
use std::sync::atomic::{AtomicBool, AtomicI64, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use etcd_client;
use etcd_client::WatchStream as CrateStream;

use crate::error::Error;
use crate::model::Event;

/// How many events may sit in the buffer: the reader stops reading the wire
/// when the limit is reached and resumes as the consumer drains.
pub const BUFFER_LIMIT: usize = 4096;

/// How long closing may take before the waiter gives up. Aborting the
/// reader finishes promptly; the bound only guards against a stuck join.
const CLOSE_TIMEOUT: Duration = Duration::from_secs(1);

/// The reason text for a cancellation etcd sent without one.
const EMPTY_CANCEL_REASON: &str = "etcd cancelled the watcher without a reason";

/// One item handed from the reader towards the consumer. An event carries
/// its buffer permit: the permit lives while the event sits in the buffer
/// and is released when the consumer pops it — that is the back pressure.
#[derive(Debug)]
pub(crate) enum Item {
    Event(Event, tokio::sync::OwnedSemaphorePermit),
    Failed(Error),
    Ended,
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

/// State shared by the reader, the supervisor and the consumer.
struct Shared {
    buffer: Mutex<VecDeque<Item>>,
    permits: Arc<tokio::sync::Semaphore>,
    /// The highest revision through which the stream received every
    /// matching change: the creation base plus every delivered event's
    /// `mod_revision`. `resume_revision` is this plus one.
    delivered: AtomicI64,
    /// The terminal outcome, recorded once and repeated afterwards:
    /// `None` inside the outer option while the stream is live, `Some(None)`
    /// for a clean end and `Some(Some(error))` for a failure.
    terminal: Mutex<Option<Option<Error>>>,
}

impl Shared {
    /// Record the terminal outcome if it is not recorded yet; the first
    /// outcome wins.
    fn end_with(&self, err: Option<Error>) {
        let mut terminal = self.terminal.lock().unwrap();
        if terminal.is_none() {
            *terminal = Some(err);
        }
    }

    /// The recorded outcome, when the stream is over.
    fn outcome(&self) -> Option<Option<Error>> {
        self.terminal.lock().unwrap().clone()
    }

    /// Resume with a fresh watch from here: everything through this
    /// revision is delivered.
    fn resume_revision(&self) -> i64 {
        self.delivered.load(Ordering::SeqCst) + 1
    }
}

fn push(shared: &Shared, item: Item) {
    shared.buffer.lock().unwrap().push_back(item);
}

/// Pop the next item; the event's buffer permit is dropped here, which
/// releases it back to the reader.
fn pop(shared: &Shared) -> Option<Item> {
    shared.buffer.lock().unwrap().pop_front()
}

/// True when a terminal item already sits in the buffer or the outcome is
/// recorded.
fn has_terminal(shared: &Shared) -> bool {
    if shared.outcome().is_some() {
        return true;
    }
    shared
        .buffer
        .lock()
        .unwrap()
        .iter()
        .any(|item| !matches!(item, Item::Event(..)))
}

/// The watcher handles: absent until the reader tasks are spawned.
struct Tasks {
    inner_abort: tokio::task::AbortHandle,
    outer_abort: tokio::task::AbortHandle,
    join: Mutex<Option<tokio::task::JoinHandle<()>>>,
}

/// An unbounded stream of watch events with Rust-side buffering.
pub struct EventStream {
    shared: Arc<Shared>,
    /// The sender half of the wake channel, held until the reader spawns.
    wake_tx: Mutex<Option<tokio::sync::mpsc::Sender<()>>>,
    wake_rx: Arc<tokio::sync::Mutex<tokio::sync::mpsc::Receiver<()>>>,
    tasks: Mutex<Option<Tasks>>,
    closed: AtomicBool,
}

impl Drop for EventStream {
    fn drop(&mut self) {
        // Stop the tasks without waiting: nobody can await in `drop`.
        self.closed.store(true, Ordering::SeqCst);
        if let Some(tasks) = self.tasks.lock().unwrap().as_ref() {
            tasks.inner_abort.abort();
            tasks.outer_abort.abort();
        }
    }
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
            let permit = match Arc::clone(&self.shared.permits).acquire_owned().await {
                Ok(permit) => permit,
                // The semaphore is never closed; a failure means the runtime
                // is shutting down.
                Err(_) => return,
            };
            if let Some(revision) = revision {
                self.shared.delivered.fetch_max(revision, Ordering::SeqCst);
            }
            push(&self.shared, Item::Event(event, permit));
        }
    }

    /// Spawn the reader and its supervisor over any message source.
    pub(crate) fn spawn<S: MessageSource>(&mut self, source: S) {
        // The channel exists since construction; spawning twice would leave
        // the second reader without a wake sender.
        let Some(wake_tx) = self.wake_tx.lock().unwrap().take() else {
            debug_assert!(false, "the reader is already spawned");
            return;
        };
        let inner = tokio::spawn(read_loop(source, Arc::clone(&self.shared), wake_tx.clone()));
        let inner_abort = inner.abort_handle();
        let outer = tokio::spawn(supervise(inner, Arc::clone(&self.shared), wake_tx));
        let outer_abort = outer.abort_handle();
        *self.tasks.lock().unwrap() = Some(Tasks {
            inner_abort,
            outer_abort,
            join: Mutex::new(Some(outer)),
        });
    }

    /// Take the next buffered item without waiting.
    pub fn try_next(&self) -> Next {
        if self.closed.load(Ordering::SeqCst) {
            return Next::Ended(None);
        }
        match pop(&self.shared) {
            Some(Item::Event(event, _permit)) => Next::Event(event),
            Some(Item::Failed(err)) => {
                self.shared.end_with(Some(err.clone()));
                Next::Ended(Some(err))
            }
            Some(Item::Ended) => {
                self.shared.end_with(None);
                Next::Ended(None)
            }
            // The buffer is empty: if the stream is over, the outcome
            // repeats; this is what keeps a re-check from spinning.
            None => match self.shared.outcome() {
                Some(outcome) => Next::Ended(outcome),
                None => Next::Pending,
            },
        }
    }

    /// Wait until the reader reports fresh data or terminates. Returns at
    /// once when the reader is already gone: the terminal item is then
    /// waiting in the buffer.
    pub async fn wait_wake(&self) {
        let mut rx = self.wake_rx.lock().await;
        let _ = rx.recv().await;
    }

    /// Stop the reader and wait until it is really gone; further
    /// [`EventStream::try_next`] calls report a clean end.
    pub async fn close(&self) {
        self.closed.store(true, Ordering::SeqCst);
        self.shared.end_with(None);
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

    /// The highest revision through which every matching change is already
    /// received. It can run ahead of what the consumer has processed: for
    /// checkpoints use the `mod_revision` of the handled event.
    pub fn revision(&self) -> i64 {
        self.shared.delivered.load(Ordering::SeqCst)
    }

    /// The revision to resume a fresh watch from: [`EventStream::revision`]
    /// plus one.
    pub fn resume_revision(&self) -> i64 {
        self.shared.resume_revision()
    }

    /// A stream with a buffer of the given size; tests use a tiny one to
    /// exercise back pressure.
    fn with_limit(base: i64, limit: usize) -> Self {
        let (wake_tx, wake_rx) = tokio::sync::mpsc::channel(1);
        Self {
            shared: Arc::new(Shared {
                buffer: Mutex::new(VecDeque::new()),
                permits: Arc::new(tokio::sync::Semaphore::new(limit)),
                delivered: AtomicI64::new(base),
                terminal: Mutex::new(None),
            }),
            wake_tx: Mutex::new(Some(wake_tx)),
            wake_rx: Arc::new(tokio::sync::Mutex::new(wake_rx)),
            tasks: Mutex::new(None),
            closed: AtomicBool::new(false),
        }
    }

    #[cfg(test)]
    fn buffered_len(&self) -> usize {
        self.shared.buffer.lock().unwrap().len()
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

/// Await the watcher confirmation: the first response with `created` fixes
/// the revision base and hands the stream over. A cancellation, a closed
/// stream or an error before the confirmation is the error of the `watch`
/// call itself — a disconnect shapes into [`Error::Unavailable`], the class
/// of a request to a dead etcd.
pub(crate) async fn confirm<S: MessageSource>(
    mut stream: S,
    start_revision: Option<i64>,
) -> Result<Confirmed<S>, Error> {
    loop {
        match stream.message().await {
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
            Ok(Some(response)) if response.canceled() => return Err(cancel_error(&response)),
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

async fn read_loop<S: MessageSource>(
    mut source: S,
    shared: Arc<Shared>,
    wake_tx: tokio::sync::mpsc::Sender<()>,
) {
    loop {
        match source.message().await {
            Ok(Some(response)) => {
                // The server cancelled the watcher: its reason decides the
                // error the consumer sees.
                if response.canceled() {
                    let err = cancel_error(&response);
                    shared.end_with(Some(err.clone()));
                    push(&shared, Item::Failed(err));
                    let _ = wake_tx.try_send(());
                    return;
                }
                for event in response.events() {
                    // Back pressure: one permit per buffered event, held
                    // until the consumer pops it.
                    let permit = match Arc::clone(&shared.permits).acquire_owned().await {
                        Ok(permit) => permit,
                        // The semaphore is never closed; a failure means
                        // the runtime is shutting down.
                        Err(_) => return,
                    };
                    let event = Event::from(event);
                    if let Some(kv) = &event.kv {
                        shared
                            .delivered
                            .fetch_max(kv.mod_revision, Ordering::SeqCst);
                    }
                    push(&shared, Item::Event(event, permit));
                    let _ = wake_tx.try_send(());
                }
            }
            // The server closed the stream: a break, not a clean end — the
            // consumer resumes with a fresh watch.
            Ok(None) => {
                let err = Error::WatchInterrupted {
                    resume_revision: shared.resume_revision(),
                    message: "the watch stream was closed by etcd".to_string(),
                };
                shared.end_with(Some(err.clone()));
                push(&shared, Item::Failed(err));
                let _ = wake_tx.try_send(());
                return;
            }
            Err(err) => {
                let mapped = Error::from(err);
                let outcome = if mapped.is_disconnect() {
                    Error::WatchInterrupted {
                        resume_revision: shared.resume_revision(),
                        message: mapped.to_string(),
                    }
                } else {
                    mapped
                };
                shared.end_with(Some(outcome.clone()));
                push(&shared, Item::Failed(outcome));
                let _ = wake_tx.try_send(());
                return;
            }
        }
    }
}

/// Guarantee that the buffer always ends with exactly one terminal item.
async fn supervise(
    inner: tokio::task::JoinHandle<()>,
    shared: Arc<Shared>,
    wake_tx: tokio::sync::mpsc::Sender<()>,
) {
    let outcome = inner.await;
    if !has_terminal(&shared) {
        let item = match outcome {
            // A reader that returns without a terminal item is a bug; still,
            // the consumer must not hang.
            Ok(()) => Item::Ended,
            Err(err) => {
                let err = Error::Internal(format!("watch reader task failed: {err}"));
                shared.end_with(Some(err.clone()));
                Item::Failed(err)
            }
        };
        if matches!(item, Item::Ended) {
            shared.end_with(None);
        }
        push(&shared, item);
        let _ = wake_tx.try_send(());
    }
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
}
