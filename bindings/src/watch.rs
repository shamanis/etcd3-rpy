//! The watch sub-API: a stream of events over a key, a range or a prefix,
//! with Rust-side buffering and one bridge crossing per batch — async and
//! sync twins with the same arguments.
//!
//! The fast path of `__anext__` pops the buffer natively; the slow path is
//! a small Python coroutine (`etcd3_rpy._watch`) that waits for the
//! wake-up on the bridge and pops only after the awaiting coroutine
//! actually resumed. A cancelled wait therefore leaves every event in the
//! buffer - the same contract as `asyncio.Queue.get()`. The sync `next()`
//! waits on the same primitives with the GIL released.

use std::sync::Arc;

use etcd3_rpy_core::client::Client as CoreClient;
use etcd3_rpy_core::error::Error as CoreError;
use etcd3_rpy_core::model::Event as CoreEvent;
use etcd3_rpy_core::stream::{EventStream, Next as CoreNext};
use etcd3_rpy_core::watch::WatchOptions as CoreOptions;
use pyo3::conversion::IntoPyObject;
use pyo3::exceptions::{PyStopAsyncIteration, PyStopIteration};
use pyo3::prelude::*;
use pyo3::types::PyAny;
use pyo3_stub_gen::derive::{gen_stub_pyclass, gen_stub_pymethods};

use crate::bridge::future_into_py;
use crate::convert::{Bytes, resolved};
use crate::exceptions;
use crate::runtime::block_on_detached;

/// The keyword options of one watch, as Python passes them.
#[derive(Default)]
pub(crate) struct Options {
    range_end: Option<Vec<u8>>,
    prefix: bool,
    start_revision: Option<i64>,
    prev_kv: bool,
    no_put: bool,
    no_delete: bool,
}

impl Options {
    fn into_core(self) -> CoreOptions {
        CoreOptions {
            range_end: self.range_end,
            prefix: self.prefix,
            start_revision: self.start_revision,
            prev_kv: self.prev_kv,
            no_put: self.no_put,
            no_delete: self.no_delete,
        }
    }
}

/// One watch event.
#[gen_stub_pyclass]
#[pyclass]
#[derive(Clone)]
pub(crate) struct Event {
    inner: CoreEvent,
}

impl Event {
    pub(crate) fn new(inner: CoreEvent) -> Self {
        Self { inner }
    }
}

#[gen_stub_pymethods]
#[pymethods]
impl Event {
    /// The kind of the event: `"PUT"` or `"DELETE"`.
    #[getter]
    #[pyo3(name = "type")]
    #[gen_stub(override_return_type(
        type_repr = "typing.Literal['PUT', 'DELETE']",
        imports = ("typing"),
    ))]
    fn kind(&self) -> &'static str {
        self.inner.event_type.name()
    }

    /// The key-value pair of the event; the deleted key for a delete.
    #[getter]
    fn kv(&self) -> Option<crate::kv::KeyValue> {
        self.inner.kv.clone().map(crate::kv::KeyValue::new)
    }

    /// The pair before the event, when the watch requested it.
    #[getter]
    fn prev_kv(&self) -> Option<crate::kv::KeyValue> {
        self.inner.prev_kv.clone().map(crate::kv::KeyValue::new)
    }

    fn __eq__(&self, other: &Bound<'_, PyAny>) -> bool {
        match other.extract::<pyo3::PyRef<'_, Event>>() {
            Ok(other) => self.inner == other.inner,
            Err(_) => false,
        }
    }

    fn __hash__(&self) -> u64 {
        use std::hash::{Hash, Hasher};
        let mut hasher = std::collections::hash_map::DefaultHasher::new();
        self.inner.hash(&mut hasher);
        hasher.finish()
    }

    fn __repr__(&self) -> String {
        format!(
            "Event(type={}, kv={:?}, prev_kv={:?})",
            self.inner.event_type.name(),
            self.inner
                .kv
                .as_ref()
                .map(|kv| String::from_utf8_lossy(&kv.key)),
            self.inner
                .prev_kv
                .as_ref()
                .map(|kv| String::from_utf8_lossy(&kv.key)),
        )
    }
}

/// The Python-facing watch stream of the async client.
#[gen_stub_pyclass]
#[pyclass]
#[derive(Clone)]
pub(crate) struct AsyncWatchStream {
    inner: Arc<EventStream>,
}

impl AsyncWatchStream {
    fn from_core(stream: EventStream) -> Self {
        Self {
            inner: Arc::new(stream),
        }
    }

    /// The result of one buffer check for the Python slow path: `Some`
    /// event, `None` for "still empty" — errors raise directly.
    fn take<'py>(&self, py: Python<'py>) -> PyResult<Option<Bound<'py, Event>>> {
        match self.inner.try_next() {
            CoreNext::Event(event) => Ok(Some(Event::new(event).into_pyobject(py)?)),
            CoreNext::Ended(None) => Err(PyStopAsyncIteration::new_err(())),
            CoreNext::Ended(Some(err)) => Err(exceptions::map_error(py, err)),
            CoreNext::Pending => Ok(None),
        }
    }
}

#[gen_stub_pymethods]
#[pymethods]
impl AsyncWatchStream {
    /// Stop the reader; later `__anext__` raises `StopAsyncIteration`.
    #[gen_stub(override_return_type(
        type_repr = "typing.Awaitable[None]",
        imports = ("typing"),
    ))]
    fn aclose<'py>(&self, py: Python<'py>) -> PyResult<Bound<'py, PyAny>> {
        let inner = self.inner.clone();
        future_into_py(py, async move {
            inner.close().await;
            // A bare `()` crosses the bridge as an empty tuple — truthy,
            // which `async with` reads as "suppress the exception"; the
            // method promises `None`.
            Ok::<Option<()>, CoreError>(None)
        })
    }

    /// The highest revision through which every matching change is already
    /// received; may run ahead of what the consumer has processed.
    #[getter]
    fn revision(&self) -> i64 {
        self.inner.revision()
    }

    /// The revision to resume a fresh watch from: `revision` plus one.
    #[getter]
    fn resume_revision(&self) -> i64 {
        self.inner.resume_revision()
    }

    fn __aiter__(&self) -> Self {
        self.clone()
    }

    #[gen_stub(override_return_type(
        type_repr = "typing.Awaitable[Event]",
        imports = ("typing"),
    ))]
    fn __anext__<'py>(&self, py: Python<'py>) -> PyResult<Bound<'py, PyAny>> {
        match self.inner.try_next() {
            // Fast path: an event is buffered, resolve without a crossing
            // and without a Python frame.
            next @ (CoreNext::Event(_) | CoreNext::Ended(_)) => resolved(py, next),
            // Slow path: a Python coroutine waits for the wake-up and pops
            // after the awaiting coroutine actually resumed; a cancelled
            // wait therefore leaves every event in the buffer. One frame
            // per batch, not per event.
            CoreNext::Pending => {
                let module = py.import("etcd3_rpy._watch")?;
                let helper = module.getattr("next_after_wake")?;
                helper.call1((self.clone(),))
            }
        }
    }

    #[gen_stub(override_return_type(
        type_repr = "typing.Awaitable[AsyncWatchStream]",
        imports = ("typing"),
    ))]
    fn __aenter__<'py>(&self, py: Python<'py>) -> PyResult<Bound<'py, PyAny>> {
        let stream = self.clone();
        future_into_py(py, async move { Ok(stream) })
    }

    #[gen_stub(override_return_type(
        type_repr = "typing.Awaitable[None]",
        imports = ("typing"),
    ))]
    fn __aexit__<'py>(
        &self,
        py: Python<'py>,
        _exc_type: &Bound<'py, PyAny>,
        _exc_value: &Bound<'py, PyAny>,
        _traceback: &Bound<'py, PyAny>,
    ) -> PyResult<Bound<'py, PyAny>> {
        let inner = self.inner.clone();
        future_into_py(py, async move {
            inner.close().await;
            // A bare `()` crosses the bridge as an empty tuple — truthy,
            // which `async with` reads as "suppress the exception"; the
            // method promises `None`.
            Ok::<Option<()>, CoreError>(None)
        })
    }
}

/// The Python-facing watch stream of the synchronous client.
#[gen_stub_pyclass]
#[pyclass]
#[derive(Clone)]
pub(crate) struct WatchStream {
    inner: Arc<EventStream>,
}

impl WatchStream {
    fn from_core(stream: EventStream) -> Self {
        Self {
            inner: Arc::new(stream),
        }
    }
}

#[gen_stub_pymethods]
#[pymethods]
impl WatchStream {
    /// Stop the reader; later `next()` raises `StopIteration`.
    fn close<'py>(&self, py: Python<'py>) -> PyResult<()> {
        let inner = self.inner.clone();
        block_on_detached(py, async move {
            inner.close().await;
            Ok(())
        })
    }

    /// The highest revision through which every matching change is already
    /// received; may run ahead of what the consumer has processed.
    #[getter]
    fn revision(&self) -> i64 {
        self.inner.revision()
    }

    /// The revision to resume a fresh watch from: `revision` plus one.
    #[getter]
    fn resume_revision(&self) -> i64 {
        self.inner.resume_revision()
    }

    fn __iter__(&self) -> Self {
        self.clone()
    }

    /// Wait for the next event with the GIL released; `StopIteration` at
    /// the end, the same errors as the async stream otherwise.
    fn __next__<'py>(&self, py: Python<'py>) -> PyResult<Bound<'py, Event>> {
        let inner = self.inner.clone();
        match block_on_detached(py, async move {
            loop {
                match inner.try_next() {
                    CoreNext::Event(event) => return Ok(Some(event)),
                    CoreNext::Ended(None) => return Ok(None),
                    CoreNext::Ended(Some(err)) => return Err(err),
                    CoreNext::Pending => inner.wait_wake().await,
                }
            }
        }) {
            Ok(Some(event)) => Ok(Event::new(event).into_pyobject(py)?),
            Ok(None) => Err(PyStopIteration::new_err(())),
            Err(err) => Err(err),
        }
    }

    fn __enter__(&self) -> Self {
        self.clone()
    }

    /// Leaving the context closes the stream.
    fn __exit__<'py>(
        &self,
        py: Python<'py>,
        _exc_type: &Bound<'py, PyAny>,
        _exc_value: &Bound<'py, PyAny>,
        _traceback: &Bound<'py, PyAny>,
    ) -> PyResult<()> {
        self.close(py)
    }
}

/// Watch operations of the async client.
#[gen_stub_pyclass]
#[pyclass]
pub(crate) struct AsyncWatch {
    core: Arc<CoreClient>,
}

impl AsyncWatch {
    pub(crate) fn new(core: Arc<CoreClient>) -> Self {
        Self { core }
    }
}

/// Build the core options from the keyword arguments Python passed.
fn options_from(
    range_end: Option<Bytes>,
    prefix: bool,
    start_revision: Option<i64>,
    prev_kv: bool,
    no_put: bool,
    no_delete: bool,
) -> CoreOptions {
    Options {
        range_end: range_end.map(|bytes| bytes.0),
        prefix,
        start_revision,
        prev_kv,
        no_put,
        no_delete,
    }
    .into_core()
}

#[gen_stub_pymethods]
#[pymethods]
impl AsyncWatch {
    /// Start a watch, confirmed by etcd; resolves to a stream of events.
    ///
    /// The call returns only after etcd has confirmed the watcher: a
    /// change made right after it is not missed. Options are keyword-only:
    /// `range_end` (half-open `[key, range_end)`, the zero byte for all
    /// keys from the key), `prefix`, `start_revision` (inclusive),
    /// `prev_kv`, `no_put` and `no_delete`. When the connection breaks,
    /// the stream raises `EtcdWatchInterrupted` with `resume_revision`.
    // The flat argument list mirrors the Python keyword surface, which the
    // pyo3 signature builds one argument at a time.
    #[allow(clippy::too_many_arguments)]
    #[pyo3(signature = (key, *, range_end=None, prefix=false, start_revision=None,
                        prev_kv=false, no_put=false, no_delete=false))]
    #[gen_stub(override_return_type(
        type_repr = "typing.Awaitable[AsyncWatchStream]",
        imports = ("typing"),
    ))]
    fn watch<'py>(
        &self,
        py: Python<'py>,
        key: Bytes,
        #[gen_stub(override_type(
            type_repr = "typing.Optional[builtins.bytes]",
            imports = ("typing", "builtins"),
        ))]
        range_end: Option<Bytes>,
        #[gen_stub(override_type(
            type_repr = "builtins.bool",
            imports = ("builtins"),
        ))]
        prefix: bool,
        #[gen_stub(override_type(
            type_repr = "typing.Optional[builtins.int]",
            imports = ("typing", "builtins"),
        ))]
        start_revision: Option<i64>,
        #[gen_stub(override_type(
            type_repr = "builtins.bool",
            imports = ("builtins"),
        ))]
        prev_kv: bool,
        #[gen_stub(override_type(
            type_repr = "builtins.bool",
            imports = ("builtins"),
        ))]
        no_put: bool,
        #[gen_stub(override_type(
            type_repr = "builtins.bool",
            imports = ("builtins"),
        ))]
        no_delete: bool,
    ) -> PyResult<Bound<'py, PyAny>> {
        let client = self.core.clone();
        let options = options_from(
            range_end,
            prefix,
            start_revision,
            prev_kv,
            no_put,
            no_delete,
        );
        future_into_py(py, async move {
            let stream = client.watch(key.0, options).await?;
            Ok(AsyncWatchStream::from_core(stream))
        })
    }
}

/// Watch operations of the synchronous client.
#[gen_stub_pyclass]
#[pyclass]
pub(crate) struct Watch {
    core: Arc<CoreClient>,
}

impl Watch {
    pub(crate) fn new(core: Arc<CoreClient>) -> Self {
        Self { core }
    }
}

#[gen_stub_pymethods]
#[pymethods]
impl Watch {
    /// Start a watch, confirmed by etcd; returns a blocking stream of
    /// events with the same options as the async watch.
    #[allow(clippy::too_many_arguments)] // mirrors the Python keyword surface
    #[pyo3(signature = (key, *, range_end=None, prefix=false, start_revision=None,
                        prev_kv=false, no_put=false, no_delete=false))]
    fn watch<'py>(
        &self,
        py: Python<'py>,
        key: Bytes,
        #[gen_stub(override_type(
            type_repr = "typing.Optional[builtins.bytes]",
            imports = ("typing", "builtins"),
        ))]
        range_end: Option<Bytes>,
        #[gen_stub(override_type(
            type_repr = "builtins.bool",
            imports = ("builtins"),
        ))]
        prefix: bool,
        #[gen_stub(override_type(
            type_repr = "typing.Optional[builtins.int]",
            imports = ("typing", "builtins"),
        ))]
        start_revision: Option<i64>,
        #[gen_stub(override_type(
            type_repr = "builtins.bool",
            imports = ("builtins"),
        ))]
        prev_kv: bool,
        #[gen_stub(override_type(
            type_repr = "builtins.bool",
            imports = ("builtins"),
        ))]
        no_put: bool,
        #[gen_stub(override_type(
            type_repr = "builtins.bool",
            imports = ("builtins"),
        ))]
        no_delete: bool,
    ) -> PyResult<WatchStream> {
        let client = self.core.clone();
        let options = options_from(
            range_end,
            prefix,
            start_revision,
            prev_kv,
            no_put,
            no_delete,
        );
        block_on_detached(py, async move {
            client
                .watch(key.0, options)
                .await
                .map(WatchStream::from_core)
        })
    }
}

/// One buffer check for the Python slow path (`etcd3_rpy._watch`): an
/// event, or `None` for "still empty" — ends and errors raise. Deliberately
/// out of the stubs: it belongs to the internal slow path.
#[pyfunction]
fn _watch_take<'py>(
    py: Python<'py>,
    stream: &'py AsyncWatchStream,
) -> PyResult<Option<Bound<'py, Event>>> {
    stream.take(py)
}

/// The wake-up awaitable for the Python slow path: one bridge crossing that
/// resolves when the reader reports fresh data or termination.
#[pyfunction]
fn _watch_wake<'py>(py: Python<'py>, stream: &AsyncWatchStream) -> PyResult<Bound<'py, PyAny>> {
    let inner = stream.inner.clone();
    future_into_py(py, async move {
        inner.wait_wake().await;
        Ok(())
    })
}

/// Register the module's classes.
pub(crate) fn register(module: &Bound<'_, PyModule>) -> PyResult<()> {
    module.add_class::<Event>()?;
    module.add_class::<AsyncWatch>()?;
    module.add_class::<AsyncWatchStream>()?;
    module.add_class::<Watch>()?;
    module.add_class::<WatchStream>()?;
    module.add_function(wrap_pyfunction!(_watch_take, module)?)?;
    module.add_function(wrap_pyfunction!(_watch_wake, module)?)?;
    Ok(())
}
