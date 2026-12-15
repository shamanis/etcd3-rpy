//! The watch sub-API: a stream of events on one key, with Rust-side
//! buffering and one bridge crossing per batch.
//!
//! The slow path of `__anext__` is two-phase: the awaitable waits for the
//! wake-up token on the bridge and pops the buffer only when the waiting
//! coroutine actually resumed. A cancelled wait therefore leaves every
//! event in the buffer - the same contract as `asyncio.Queue.get()`.

use std::sync::{Arc, Weak};

use etcd3_rpy_core::client::Client as CoreClient;
use etcd3_rpy_core::model::Event as CoreEvent;
use etcd3_rpy_core::stream::{EventStream, Next as CoreNext};
use pyo3::IntoPyObjectExt;
use pyo3::conversion::IntoPyObject;
use pyo3::exceptions::{PyStopAsyncIteration, PyStopIteration};
use pyo3::prelude::*;
use pyo3::types::PyAny;
use pyo3_stub_gen::derive::{gen_stub_pyclass, gen_stub_pymethods};

use crate::bridge::future_into_py;
use crate::convert::{Bytes, resolved};
use crate::exceptions;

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

    fn __eq__(&self, other: &Event) -> bool {
        self.inner == other.inner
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

/// The awaitable of the slow path: wait for the wake-up token, then pop the
/// buffer. Stateless - every `__next__` step either finishes the await or
/// yields the next wake-up future for the driver to await.
// An internal detail of the slow path: never named in a stub, users only
// ever await it through `__anext__`.
#[pyclass]
struct WatchAwaitable {
    stream: Weak<EventStream>,
}

impl WatchAwaitable {
    fn new(stream: &Arc<EventStream>) -> Self {
        Self {
            stream: Arc::downgrade(stream),
        }
    }
}

// The driver of `await` iterates this object: every step returns either the
// wake-up future (to be awaited) or raises `StopIteration` with the event.
#[pymethods]
impl WatchAwaitable {
    fn __iter__(&self) -> Self {
        WatchAwaitable {
            stream: self.stream.clone(),
        }
    }

    fn __await__(&self) -> Self {
        self.__iter__()
    }

    fn __next__<'py>(&self, py: Python<'py>) -> PyResult<Bound<'py, PyAny>> {
        let stream = match self.stream.upgrade() {
            Some(stream) => stream,
            // The stream is gone: the await is over.
            None => return Err(PyStopAsyncIteration::new_err(())),
        };
        match stream.try_next() {
            CoreNext::Event(event) => {
                let value = Event::new(event).into_py_any(py)?;
                Err(PyStopIteration::new_err((value,)))
            }
            CoreNext::Ended(None) => Err(PyStopAsyncIteration::new_err(())),
            CoreNext::Ended(Some(err)) => Err(exceptions::map_error(py, err)),
            CoreNext::Pending => {
                let stream = Arc::downgrade(&stream);
                future_into_py(py, async move {
                    if let Some(stream) = stream.upgrade() {
                        stream.wait_wake().await;
                    }
                    Ok(())
                })
            }
        }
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
            Ok(())
        })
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
            // Fast path: an event is buffered, resolve without a crossing.
            next @ (CoreNext::Event(_) | CoreNext::Ended(_)) => resolved(py, next),
            // Slow path: one crossing for the wake-up, pop on resume.
            CoreNext::Pending => {
                let awaitable = WatchAwaitable::new(&self.inner);
                Ok(awaitable.into_pyobject(py)?.into_any())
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
        type_repr = "typing.Awaitable[builtins.bool]",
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
            Ok(false)
        })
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

#[gen_stub_pymethods]
#[pymethods]
impl AsyncWatch {
    /// Start a watch on one key; resolves to a stream of events.
    #[gen_stub(override_return_type(
        type_repr = "typing.Awaitable[AsyncWatchStream]",
        imports = ("typing"),
    ))]
    fn watch<'py>(&self, py: Python<'py>, key: Bytes) -> PyResult<Bound<'py, PyAny>> {
        let client = self.core.clone();
        future_into_py(py, async move {
            let stream = client.watch(key.0).await?;
            Ok(AsyncWatchStream::from_core(stream))
        })
    }
}

/// Register the module's classes.
pub(crate) fn register(module: &Bound<'_, PyModule>) -> PyResult<()> {
    module.add_class::<Event>()?;
    module.add_class::<AsyncWatch>()?;
    module.add_class::<AsyncWatchStream>()?;
    Ok(())
}
