//! The event stream: a reader task that never touches Python, a bounded
//! buffer, and supervision that guarantees the consumer always terminates.
//!
//! The reader polls the client's watch stream, converts responses into
//! model events and appends them to the buffer, releasing one wake-up token
//! per batch. The consumer pops the buffer synchronously and, when it is
//! empty, awaits the token. A supervisor watches the reader: whatever way
//! the reader ends — clean end, error, or panic — exactly one terminal item
//! lands in the buffer, so the consumer never waits forever.

use std::collections::VecDeque;
use std::sync::atomic::{AtomicBool, Ordering};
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

struct CrateSource(CrateStream);

impl MessageSource for CrateSource {
    async fn message(&mut self) -> Result<Option<etcd_client::WatchResponse>, etcd_client::Error> {
        self.0.message().await
    }
}

/// State shared by the reader, the supervisor and the consumer.
struct Shared {
    buffer: Mutex<VecDeque<Item>>,
    permits: Arc<tokio::sync::Semaphore>,
}

fn push(shared: &Shared, item: Item) {
    shared.buffer.lock().unwrap().push_back(item);
}

/// Pop the next item; the event's buffer permit is dropped here, which
/// releases it back to the reader.
fn pop(shared: &Shared) -> Option<Item> {
    shared.buffer.lock().unwrap().pop_front()
}

/// True when a terminal item already sits in the buffer.
fn has_terminal(shared: &Shared) -> bool {
    shared
        .buffer
        .lock()
        .unwrap()
        .iter()
        .any(|item| !matches!(item, Item::Event(..)))
}

/// An unbounded stream of watch events with Rust-side buffering.
pub struct EventStream {
    shared: Arc<Shared>,
    wake_rx: Arc<tokio::sync::Mutex<tokio::sync::mpsc::Receiver<()>>>,
    inner_abort: tokio::task::AbortHandle,
    outer_abort: tokio::task::AbortHandle,
    join: Mutex<Option<tokio::task::JoinHandle<()>>>,
    closed: AtomicBool,
}

impl Drop for EventStream {
    fn drop(&mut self) {
        // Stop the tasks without waiting: nobody can await in `drop`.
        self.closed.store(true, Ordering::SeqCst);
        self.inner_abort.abort();
        self.outer_abort.abort();
    }
}

impl EventStream {
    /// Start a watch stream reader on the current tokio runtime.
    pub(crate) fn start(stream: CrateStream) -> Self {
        Self::spawn(CrateSource(stream))
    }

    /// Spawn the reader and its supervisor over any message source.
    pub(crate) fn spawn<S: MessageSource>(source: S) -> Self {
        Self::spawn_inner(source, BUFFER_LIMIT)
    }

    fn spawn_inner<S: MessageSource>(source: S, limit: usize) -> Self {
        let (wake_tx, wake_rx) = tokio::sync::mpsc::channel(1);
        let shared = Arc::new(Shared {
            buffer: Mutex::new(VecDeque::new()),
            permits: Arc::new(tokio::sync::Semaphore::new(limit)),
        });
        let inner = tokio::spawn(read_loop(source, Arc::clone(&shared), wake_tx.clone()));
        let inner_abort = inner.abort_handle();
        let outer = tokio::spawn(supervise(inner, Arc::clone(&shared), wake_tx));
        Self {
            shared,
            wake_rx: Arc::new(tokio::sync::Mutex::new(wake_rx)),
            inner_abort,
            outer_abort: outer.abort_handle(),
            join: Mutex::new(Some(outer)),
            closed: AtomicBool::new(false),
        }
    }

    /// Take the next buffered item without waiting.
    pub fn try_next(&self) -> Next {
        if self.closed.load(Ordering::SeqCst) {
            return Next::Ended(None);
        }
        match pop(&self.shared) {
            Some(Item::Event(event, _permit)) => Next::Event(event),
            Some(Item::Failed(err)) => Next::Ended(Some(err)),
            Some(Item::Ended) => Next::Ended(None),
            None => Next::Pending,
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
        self.inner_abort.abort();
        self.outer_abort.abort();
        let join = self.join.lock().unwrap().take();
        if let Some(join) = join {
            // The reader is aborted; joining is a formality unless something
            // is stuck, and then the timeout keeps the caller moving.
            let _ = tokio::time::timeout(CLOSE_TIMEOUT, join).await;
        }
    }

    /// How many items currently sit in the buffer; tests only.
    #[cfg(test)]
    fn buffered_len(&self) -> usize {
        self.shared.buffer.lock().unwrap().len()
    }

    /// A stream with a test-sized buffer, to exercise back pressure.
    #[cfg(test)]
    fn spawn_with_limit<S: MessageSource>(source: S, limit: usize) -> Self {
        Self::spawn_inner(source, limit)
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
                // The server cancelled the watch: the stream is over.
                if response.canceled() {
                    push(&shared, Item::Ended);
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
                    push(&shared, Item::Event(Event::from(event), permit));
                    let _ = wake_tx.try_send(());
                }
            }
            Ok(None) => {
                push(&shared, Item::Ended);
                let _ = wake_tx.try_send(());
                return;
            }
            Err(err) => {
                push(&shared, Item::Failed(Error::from(err)));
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
            Err(err) => Item::Failed(Error::Internal(format!("watch reader task failed: {err}"))),
        };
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
    use std::sync::atomic::{AtomicBool, Ordering};
    use std::time::Duration;

    const TIMEOUT: Duration = Duration::from_secs(2);

    fn event(key: &[u8], value: &[u8]) -> etcd_client::WatchResponse {
        etcd_client::WatchResponse(PbWatchResponse {
            events: vec![PbEvent {
                r#type: 0, // PUT
                kv: Some(PbKeyValue {
                    key: key.to_vec(),
                    value: value.to_vec(),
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
                flag.store(true, Ordering::SeqCst);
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

    #[tokio::test]
    async fn events_arrive_in_order_and_completeness() {
        let source = FakeSource::replay(vec![
            Ok(Some(event(b"a", b"1"))),
            Ok(Some(event(b"b", b"2"))),
            Ok(Some(event(b"c", b"3"))),
        ]);
        let stream = EventStream::spawn(source);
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
    async fn clean_end_terminates_the_consumer() {
        let source = FakeSource::replay(vec![
            Ok(Some(event(b"a", b"1"))),
            Ok(None), // the watch stream closed cleanly
        ]);
        let stream = EventStream::spawn(source);
        let next = drain_to_terminal(&stream).await;
        assert!(matches!(next, Next::Ended(None)), "got {next:?}");
    }

    #[tokio::test]
    async fn error_is_delivered_after_the_buffered_events() {
        let source = FakeSource::replay(vec![
            Ok(Some(event(b"a", b"1"))),
            Err(etcd_client::Error::WatchError("gone".into())),
        ]);
        let stream = EventStream::spawn(source);
        // The event buffered before the failure comes out first.
        let first = next_event(&stream).await;
        assert_eq!(first.kv.unwrap().key, b"a".to_vec());
        let next = drain_to_terminal(&stream).await;
        match next {
            Next::Ended(Some(Error::Unavailable(message))) => {
                assert!(message.contains("watch stream closed"), "{message}");
            }
            other => panic!("expected a failed end, got {other:?}"),
        }
    }

    #[tokio::test]
    async fn reader_panic_terminates_the_consumer() {
        let stream = EventStream::spawn(FakeSource::panicking());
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
    async fn server_cancelled_watch_ends_the_stream() {
        let source = FakeSource::replay(vec![Ok(Some(canceled_response()))]);
        let stream = EventStream::spawn(source);
        let next = drain_to_terminal(&stream).await;
        assert!(matches!(next, Next::Ended(None)), "got {next:?}");
    }

    #[tokio::test]
    async fn close_stops_the_reader_within_a_second() {
        let stream = EventStream::spawn(FakeSource::hanging());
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
        let stream = EventStream::spawn(FakeSource::hanging().with_drop_flag(Arc::clone(&flag)));
        drop(stream);
        // Give the runtime a chance to drop the aborted task's future.
        tokio::task::yield_now().await;
        tokio::time::sleep(Duration::from_millis(50)).await;
        assert!(
            flag.load(Ordering::SeqCst),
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
        let stream = EventStream::spawn_with_limit(source, 2);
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
        let stream = EventStream::spawn_with_limit(source, 4);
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
}
