//! Watch delivery for the prototype: a reader task that never calls
//! Python, and two schemes for handing events to the Python side.
//!
//! W1 ("per event"): the reader pushes into a bounded mpsc channel;
//! `__anext__` makes one bridge crossing per event.
//! W2 ("per batch"): the reader appends to a Rust-side buffer and wakes a
//! one-slot token channel; `__anext__` drains the buffer under the GIL
//! without a crossing and crosses the bridge only when the buffer is empty.

use std::collections::VecDeque;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex};

use etcd3_rpy_core::proto::etcd_client;
use pyo3::IntoPyObjectExt;
use pyo3::conversion::IntoPyObject;
use pyo3::exceptions::{PyStopAsyncIteration, PyValueError};
use pyo3::intern;
use pyo3::prelude::*;
use pyo3_stub_gen::derive::{gen_stub_pyclass, gen_stub_pyfunction};

use super::client::ProtoClient;
use super::error::map_client_error;

/// One item handed from the reader task towards Python.
enum WatchItem {
    Event(etcd_client::Event),
    Failed(etcd_client::Error),
    Ended,
}

/// Bound of the W1 channel (back pressure on the reader).
const W1_CHANNEL: usize = 1024;
/// Bound of the W2 buffer (one semaphore permit per buffered event).
const W2_LIMIT: usize = 4096;

#[derive(Clone, Copy, PartialEq, Eq)]
enum Scheme {
    PerEvent,
    PerBatch,
}

impl Scheme {
    fn parse(scheme: &str) -> PyResult<Self> {
        match scheme {
            "w1" => Ok(Scheme::PerEvent),
            "w2" => Ok(Scheme::PerBatch),
            other => Err(PyValueError::new_err(format!(
                "unknown watch scheme {other:?}: use \"w1\" or \"w2\""
            ))),
        }
    }
}

/// Rust-side buffer shared by the W2 reader and the Python-facing class.
struct W2Shared {
    buffer: Mutex<VecDeque<WatchItem>>,
    permits: Arc<tokio::sync::Semaphore>,
}

fn pop_w2(shared: &W2Shared) -> Option<WatchItem> {
    let mut buffer = shared.buffer.lock().unwrap();
    let item = buffer.pop_front();
    if matches!(item, Some(WatchItem::Event(_))) {
        // one permit released per consumed event keeps the buffer bounded
        shared.permits.add_permits(1);
    }
    item
}

fn convert_item(item: WatchItem) -> PyResult<ProtoEvent> {
    match item {
        WatchItem::Event(event) => Ok(proto_event_from(&event)),
        WatchItem::Ended => Err(PyStopAsyncIteration::new_err(())),
        WatchItem::Failed(err) => Err(map_client_error(err)),
    }
}

/// The Python-visible event object.
#[gen_stub_pyclass]
#[pyclass]
pub struct ProtoEvent {
    #[pyo3(get)]
    key: Vec<u8>,
    #[pyo3(get)]
    value: Option<Vec<u8>>,
    #[pyo3(get)]
    is_delete: bool,
    #[pyo3(get)]
    revision: i64,
}

fn proto_event_from(event: &etcd_client::Event) -> ProtoEvent {
    let is_delete = event.event_type() == etcd_client::EventType::Delete;
    let kv = event.kv();
    let value = if is_delete {
        None
    } else {
        kv.and_then(|kv| {
            let value = kv.value();
            if value.is_empty() {
                None
            } else {
                Some(value.to_vec())
            }
        })
    };
    ProtoEvent {
        key: kv.map(|kv| kv.key().to_vec()).unwrap_or_default(),
        value,
        is_delete,
        revision: kv.map(|kv| kv.mod_revision()).unwrap_or_default(),
    }
}

/// An asyncio future that is already resolved; used on the W2 fast path,
/// where the buffer is drained without a bridge crossing.
fn resolved_future<'py, T>(py: Python<'py>, result: PyResult<T>) -> PyResult<Bound<'py, PyAny>>
where
    T: for<'any> IntoPyObject<'any>,
{
    let loop_ = py
        .import("asyncio")?
        .call_method0(intern!(py, "get_running_loop"))?;
    let future = loop_.call_method0(intern!(py, "create_future"))?;
    match result {
        Ok(value) => {
            let value = value.into_py_any(py)?;
            future.call_method1(intern!(py, "set_result"), (value,))?;
        }
        Err(err) => {
            future.call_method1(intern!(py, "set_exception"), (err.value(py),))?;
        }
    }
    Ok(future)
}

/// The Python-facing watch stream.
#[gen_stub_pyclass]
#[pyclass]
pub struct WatchStream {
    scheme: Scheme,
    /// W1: the reader pushes items here; `__anext__` awaits `recv()`.
    rx: Arc<tokio::sync::Mutex<tokio::sync::mpsc::Receiver<WatchItem>>>,
    /// W2: the Rust-side buffer.
    shared: Option<Arc<W2Shared>>,
    /// W2: one-slot token channel the reader wakes per batch.
    wake_rx: Option<Arc<tokio::sync::Mutex<tokio::sync::mpsc::Receiver<()>>>>,
    reader: tokio::task::AbortHandle,
    closed: AtomicBool,
}

impl Drop for WatchStream {
    fn drop(&mut self) {
        self.reader.abort();
    }
}

#[pymethods]
impl WatchStream {
    /// Async-iterator protocol: resolves to the next event, raises
    /// `StopAsyncIteration` at the end of the stream.
    fn __anext__<'py>(&self, py: Python<'py>) -> PyResult<Bound<'py, PyAny>> {
        if self.closed.load(Ordering::SeqCst) {
            return resolved_future::<()>(py, Err(PyStopAsyncIteration::new_err(())));
        }
        match self.scheme {
            Scheme::PerEvent => {
                let rx = Arc::clone(&self.rx);
                pyo3_async_runtimes::tokio::future_into_py(py, async move {
                    let mut guard = rx.lock().await;
                    match guard.recv().await {
                        Some(item) => match convert_item(item) {
                            Ok(event) => Ok(event),
                            Err(err) => Err(err),
                        },
                        // the reader is gone: the stream is over
                        None => Err(PyStopAsyncIteration::new_err(())),
                    }
                })
            }
            Scheme::PerBatch => {
                let shared = self.shared.as_ref().expect("w2 state present");
                // fast path: drain the buffer under the GIL, no crossing
                if let Some(item) = pop_w2(shared) {
                    return resolved_future(py, convert_item(item));
                }
                // slow path: cross the bridge once per batch
                let shared = Arc::clone(shared);
                let wake = Arc::clone(self.wake_rx.as_ref().expect("w2 wake channel"));
                pyo3_async_runtimes::tokio::future_into_py(py, async move {
                    loop {
                        if let Some(item) = pop_w2(&shared) {
                            return convert_item(item);
                        }
                        let _ = wake.lock().await.recv().await;
                    }
                })
            }
        }
    }

    /// Stop the reader; later `__anext__` calls raise `StopAsyncIteration`.
    fn aclose<'py>(&self, py: Python<'py>) -> PyResult<Bound<'py, PyAny>> {
        self.closed.store(true, Ordering::SeqCst);
        self.reader.abort();
        pyo3_async_runtimes::tokio::future_into_py(py, async { Ok(()) })
    }
}

/// Start a watch; resolves to a [`WatchStream`].
#[gen_stub_pyfunction]
#[pyfunction]
fn par_watch<'py>(
    py: Python<'py>,
    client: &ProtoClient,
    key: Vec<u8>,
    scheme: &str,
) -> PyResult<Bound<'py, PyAny>> {
    let scheme = Scheme::parse(scheme)?;
    let mut client = client.client.clone();
    pyo3_async_runtimes::tokio::future_into_py(py, async move {
        let stream = etcd3_rpy_core::proto::watch(&mut client, key)
            .await
            .map_err(map_client_error)?;
        Ok(start_reader(scheme, stream))
    })
}

/// Start a watch on everything under `prefix`; resolves to a [`WatchStream`].
#[gen_stub_pyfunction]
#[pyfunction]
fn par_watch_prefix<'py>(
    py: Python<'py>,
    client: &ProtoClient,
    prefix: Vec<u8>,
    scheme: &str,
) -> PyResult<Bound<'py, PyAny>> {
    let scheme = Scheme::parse(scheme)?;
    let mut client = client.client.clone();
    pyo3_async_runtimes::tokio::future_into_py(py, async move {
        let stream = etcd3_rpy_core::proto::watch_prefix(&mut client, prefix)
            .await
            .map_err(map_client_error)?;
        Ok(start_reader(scheme, stream))
    })
}

/// Append an item to the W2 buffer and wake the token channel.
fn push_w2(shared: &W2Shared, wake_tx: &tokio::sync::mpsc::Sender<()>, item: WatchItem) {
    let mut buffer = shared.buffer.lock().unwrap();
    buffer.push_back(item);
    drop(buffer);
    let _ = wake_tx.try_send(());
}

/// Spawn the reader task for the scheme; runs on the library runtime.
fn start_reader(scheme: Scheme, mut stream: etcd_client::WatchStream) -> WatchStream {
    match scheme {
        Scheme::PerEvent => {
            let (tx, rx) = tokio::sync::mpsc::channel(W1_CHANNEL);
            let handle = tokio::spawn(async move {
                loop {
                    match stream.message().await {
                        Ok(Some(response)) => {
                            for event in response.events() {
                                if tx.send(WatchItem::Event(event.clone())).await.is_err() {
                                    return;
                                }
                            }
                        }
                        Ok(None) => {
                            let _ = tx.send(WatchItem::Ended).await;
                            return;
                        }
                        Err(err) => {
                            let _ = tx.send(WatchItem::Failed(err)).await;
                            return;
                        }
                    }
                }
            });
            WatchStream {
                scheme,
                rx: Arc::new(tokio::sync::Mutex::new(rx)),
                shared: None,
                wake_rx: None,
                reader: handle.abort_handle(),
                closed: AtomicBool::new(false),
            }
        }
        Scheme::PerBatch => {
            let shared = Arc::new(W2Shared {
                buffer: Mutex::new(VecDeque::new()),
                permits: Arc::new(tokio::sync::Semaphore::new(W2_LIMIT)),
            });
            let (wake_tx, wake_rx) = tokio::sync::mpsc::channel::<()>(1);
            let buffer_shared = Arc::clone(&shared);
            let handle = tokio::spawn(async move {
                loop {
                    match stream.message().await {
                        Ok(Some(response)) => {
                            for event in response.events() {
                                // bound the buffer: one permit per event
                                if buffer_shared.permits.acquire().await.is_err() {
                                    return;
                                }
                                push_w2(&buffer_shared, &wake_tx, WatchItem::Event(event.clone()));
                            }
                        }
                        Ok(None) => {
                            push_w2(&buffer_shared, &wake_tx, WatchItem::Ended);
                            return;
                        }
                        Err(err) => {
                            push_w2(&buffer_shared, &wake_tx, WatchItem::Failed(err));
                            return;
                        }
                    }
                }
            });
            WatchStream {
                scheme,
                // W1 only; a dummy channel keeps the field non-optional
                rx: Arc::new(tokio::sync::Mutex::new(tokio::sync::mpsc::channel(1).1)),
                shared: Some(shared),
                wake_rx: Some(Arc::new(tokio::sync::Mutex::new(wake_rx))),
                reader: handle.abort_handle(),
                closed: AtomicBool::new(false),
            }
        }
    }
}

/// Register the module's functions and classes.
pub fn register(module: &Bound<'_, PyModule>) -> PyResult<()> {
    module.add_function(wrap_pyfunction!(par_watch, module)?)?;
    module.add_function(wrap_pyfunction!(par_watch_prefix, module)?)?;
    module.add_class::<WatchStream>()?;
    module.add_class::<ProtoEvent>()?;
    Ok(())
}
