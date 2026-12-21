//! The lease sub-API: grants, revocations, lease state, one renewals and
//! the background renewal stream — async and sync.

use std::sync::Arc;

use etcd3_rpy_core::client::Client as CoreClient;
use etcd3_rpy_core::error::Error as CoreError;
use etcd3_rpy_core::stream::{
    KeepAliveNext as CoreKeepAliveNext, KeepAliveStream as CoreKeepAliveStream,
};
use pyo3::conversion::IntoPyObject;
use pyo3::exceptions::{PyStopAsyncIteration, PyStopIteration};
use pyo3::prelude::*;
use pyo3_stub_gen::derive::{gen_stub_pyclass, gen_stub_pymethods};

use crate::bridge::future_into_py;
use crate::convert::{Bytes, resolved_result};
use crate::exceptions;
use crate::kv::ResponseHeader;
use crate::runtime::block_on_detached;

/// The response to a grant.
#[gen_stub_pyclass]
#[pyclass]
#[derive(Clone)]
pub(crate) struct LeaseGrantResponse {
    inner: etcd3_rpy_core::model::LeaseGrantResponse,
}

impl LeaseGrantResponse {
    pub(crate) fn new(inner: etcd3_rpy_core::model::LeaseGrantResponse) -> Self {
        Self { inner }
    }
}

#[gen_stub_pymethods]
#[pymethods]
impl LeaseGrantResponse {
    /// The identifier to attach keys with.
    #[getter]
    fn id(&self) -> i64 {
        self.inner.id
    }

    /// The TTL etcd chose; never below its minimum.
    #[getter]
    fn ttl(&self) -> i64 {
        self.inner.ttl
    }

    #[getter]
    fn header(&self) -> ResponseHeader {
        ResponseHeader::new(self.inner.header)
    }

    fn __eq__(&self, other: &Bound<'_, PyAny>) -> bool {
        match other.extract::<pyo3::PyRef<'_, LeaseGrantResponse>>() {
            Ok(other) => self.inner == other.inner,
            Err(_) => false,
        }
    }

    fn __repr__(&self) -> String {
        format!(
            "LeaseGrantResponse(id={}, ttl={})",
            self.inner.id, self.inner.ttl
        )
    }
}

/// The response to a revoke: the attached keys are already deleted.
#[gen_stub_pyclass]
#[pyclass]
#[derive(Clone)]
pub(crate) struct LeaseRevokeResponse {
    inner: etcd3_rpy_core::model::LeaseRevokeResponse,
}

impl LeaseRevokeResponse {
    pub(crate) fn new(inner: etcd3_rpy_core::model::LeaseRevokeResponse) -> Self {
        Self { inner }
    }
}

#[gen_stub_pymethods]
#[pymethods]
impl LeaseRevokeResponse {
    #[getter]
    fn header(&self) -> ResponseHeader {
        ResponseHeader::new(self.inner.header)
    }

    fn __eq__(&self, other: &Bound<'_, PyAny>) -> bool {
        match other.extract::<pyo3::PyRef<'_, LeaseRevokeResponse>>() {
            Ok(other) => self.inner == other.inner,
            Err(_) => false,
        }
    }

    fn __repr__(&self) -> String {
        "LeaseRevokeResponse()".to_string()
    }
}

/// The state of a lease: the remaining TTL, the granted one, and the keys
/// attached when the query asked for them.
#[gen_stub_pyclass]
#[pyclass]
#[derive(Clone)]
pub(crate) struct LeaseTimeToLiveResponse {
    inner: etcd3_rpy_core::model::LeaseTimeToLiveResponse,
}

impl LeaseTimeToLiveResponse {
    pub(crate) fn new(inner: etcd3_rpy_core::model::LeaseTimeToLiveResponse) -> Self {
        Self { inner }
    }
}

#[gen_stub_pymethods]
#[pymethods]
impl LeaseTimeToLiveResponse {
    #[getter]
    fn id(&self) -> i64 {
        self.inner.id
    }

    /// The remaining TTL in seconds.
    #[getter]
    fn ttl(&self) -> i64 {
        self.inner.ttl
    }

    /// The TTL the lease was granted with.
    #[getter]
    fn granted_ttl(&self) -> i64 {
        self.inner.granted_ttl
    }

    /// The keys attached to the lease; empty unless the query asked for
    /// them.
    #[getter]
    fn keys(&self) -> Vec<Bytes> {
        self.inner.keys.iter().cloned().map(Bytes).collect()
    }

    #[getter]
    fn header(&self) -> ResponseHeader {
        ResponseHeader::new(self.inner.header)
    }

    fn __eq__(&self, other: &Bound<'_, PyAny>) -> bool {
        match other.extract::<pyo3::PyRef<'_, LeaseTimeToLiveResponse>>() {
            Ok(other) => self.inner == other.inner,
            Err(_) => false,
        }
    }

    fn __repr__(&self) -> String {
        format!(
            "LeaseTimeToLiveResponse(id={}, ttl={}, granted_ttl={}, keys={})",
            self.inner.id,
            self.inner.ttl,
            self.inner.granted_ttl,
            self.inner.keys.len(),
        )
    }
}

/// One confirmed renewal.
#[gen_stub_pyclass]
#[pyclass]
#[derive(Clone)]
pub(crate) struct LeaseKeepAliveResponse {
    inner: etcd3_rpy_core::model::LeaseKeepAliveResponse,
}

impl LeaseKeepAliveResponse {
    pub(crate) fn new(inner: etcd3_rpy_core::model::LeaseKeepAliveResponse) -> Self {
        Self { inner }
    }
}

#[gen_stub_pymethods]
#[pymethods]
impl LeaseKeepAliveResponse {
    #[getter]
    fn id(&self) -> i64 {
        self.inner.id
    }

    /// The TTL the lease was renewed to.
    #[getter]
    fn ttl(&self) -> i64 {
        self.inner.ttl
    }

    #[getter]
    fn header(&self) -> ResponseHeader {
        ResponseHeader::new(self.inner.header)
    }

    fn __eq__(&self, other: &Bound<'_, PyAny>) -> bool {
        match other.extract::<pyo3::PyRef<'_, LeaseKeepAliveResponse>>() {
            Ok(other) => self.inner == other.inner,
            Err(_) => false,
        }
    }

    fn __repr__(&self) -> String {
        format!(
            "LeaseKeepAliveResponse(id={}, ttl={})",
            self.inner.id, self.inner.ttl
        )
    }
}

/// The Python-facing renewal stream of the async client.
#[gen_stub_pyclass]
#[pyclass]
#[derive(Clone)]
pub(crate) struct AsyncKeepAliveStream {
    inner: Arc<CoreKeepAliveStream>,
}

impl AsyncKeepAliveStream {
    fn from_core(stream: CoreKeepAliveStream) -> Self {
        Self {
            inner: Arc::new(stream),
        }
    }

    /// The result of one buffer check for the Python slow path: `Some`
    /// renewal, `None` for "still empty" — errors raise directly.
    fn take<'py>(&self, py: Python<'py>) -> PyResult<Option<Bound<'py, LeaseKeepAliveResponse>>> {
        match self.inner.try_next() {
            CoreKeepAliveNext::Renewal(response) => Ok(Some(
                LeaseKeepAliveResponse::new(response).into_pyobject(py)?,
            )),
            CoreKeepAliveNext::Ended(None) => Err(PyStopAsyncIteration::new_err(())),
            CoreKeepAliveNext::Ended(Some(err)) => Err(exceptions::map_error(py, err)),
            CoreKeepAliveNext::Pending => Ok(None),
        }
    }
}

#[gen_stub_pymethods]
#[pymethods]
impl AsyncKeepAliveStream {
    /// The lease the stream renews.
    #[getter]
    fn id(&self) -> i64 {
        self.inner.id()
    }

    /// Stop the renewal; later `__anext__` raises `StopAsyncIteration`.
    /// Without renewals the lease expires after its TTL.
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

    fn __aiter__(&self) -> Self {
        self.clone()
    }

    #[gen_stub(override_return_type(
        type_repr = "typing.Awaitable[LeaseKeepAliveResponse]",
        imports = ("typing"),
    ))]
    fn __anext__<'py>(&self, py: Python<'py>) -> PyResult<Bound<'py, PyAny>> {
        match self.inner.try_next() {
            // Fast path: a renewal is buffered, resolve without a crossing.
            CoreKeepAliveNext::Renewal(response) => {
                resolved_result(py, Ok(LeaseKeepAliveResponse::new(response)))
            }
            CoreKeepAliveNext::Ended(None) => resolved_result::<LeaseKeepAliveResponse>(
                py,
                Err(PyStopAsyncIteration::new_err(())),
            ),
            CoreKeepAliveNext::Ended(Some(err)) => {
                let error = exceptions::map_error(py, err);
                resolved_result::<LeaseKeepAliveResponse>(py, Err(error))
            }
            // Slow path: a Python coroutine waits for the wake-up and pops
            // after the awaiting coroutine actually resumed — the same
            // contract as the watch stream and `asyncio.Queue.get()`.
            CoreKeepAliveNext::Pending => {
                let module = py.import("etcd3_rpy._watch")?;
                let take = module.getattr("_lease_take")?;
                let wake = module.getattr("_lease_wake")?;
                let helper = module.getattr("next_after")?;
                helper.call1((take, wake, self.clone()))
            }
        }
    }

    #[gen_stub(override_return_type(
        type_repr = "typing.Awaitable[AsyncKeepAliveStream]",
        imports = ("typing"),
    ))]
    fn __aenter__<'py>(&self, py: Python<'py>) -> PyResult<Bound<'py, PyAny>> {
        let stream = self.clone();
        future_into_py(py, async move { Ok(stream) })
    }

    /// Leaving the context stops the renewal.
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

/// The Python-facing renewal stream of the synchronous client.
#[gen_stub_pyclass]
#[pyclass]
#[derive(Clone)]
pub(crate) struct KeepAliveStream {
    inner: Arc<CoreKeepAliveStream>,
}

impl KeepAliveStream {
    fn from_core(stream: CoreKeepAliveStream) -> Self {
        Self {
            inner: Arc::new(stream),
        }
    }
}

#[gen_stub_pymethods]
#[pymethods]
impl KeepAliveStream {
    /// The lease the stream renews.
    #[getter]
    fn id(&self) -> i64 {
        self.inner.id()
    }

    /// Stop the renewal; later `next()` raises `StopIteration`.
    fn close<'py>(&self, py: Python<'py>) -> PyResult<()> {
        let inner = self.inner.clone();
        block_on_detached(py, async move {
            inner.close().await;
            Ok(())
        })
    }

    fn __iter__(&self) -> Self {
        self.clone()
    }

    /// Wait for the next renewal with the GIL released; `StopIteration` at
    /// the end, the same errors as the async stream otherwise.
    fn __next__<'py>(&self, py: Python<'py>) -> PyResult<Bound<'py, LeaseKeepAliveResponse>> {
        let inner = self.inner.clone();
        match block_on_detached(py, async move {
            loop {
                match inner.try_next() {
                    CoreKeepAliveNext::Renewal(response) => return Ok(Some(response)),
                    CoreKeepAliveNext::Ended(None) => return Ok(None),
                    CoreKeepAliveNext::Ended(Some(err)) => return Err(err),
                    CoreKeepAliveNext::Pending => inner.wait_wake().await,
                }
            }
        }) {
            Ok(Some(response)) => Ok(LeaseKeepAliveResponse::new(response).into_pyobject(py)?),
            Ok(None) => Err(PyStopIteration::new_err(())),
            // block_on_detached already mapped the core error.
            Err(err) => Err(err),
        }
    }

    fn __enter__(&self) -> Self {
        self.clone()
    }

    /// Leaving the context stops the renewal.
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

/// Lease operations of the async client.
#[gen_stub_pyclass]
#[pyclass]
pub(crate) struct AsyncLease {
    core: Arc<CoreClient>,
}

impl AsyncLease {
    pub(crate) fn new(core: Arc<CoreClient>) -> Self {
        Self { core }
    }
}

#[gen_stub_pymethods]
#[pymethods]
impl AsyncLease {
    /// Grant a lease that expires after `ttl` seconds without a renewal;
    /// `lease_id` (0 lets etcd pick one) requests a concrete identifier.
    /// The answer's `ttl` is what etcd chose — never below its minimum.
    #[pyo3(signature = (ttl, *, lease_id=0))]
    #[gen_stub(override_return_type(
        type_repr = "typing.Awaitable[LeaseGrantResponse]",
        imports = ("typing"),
    ))]
    fn grant<'py>(&self, py: Python<'py>, ttl: i64, lease_id: i64) -> PyResult<Bound<'py, PyAny>> {
        let client = self.core.clone();
        future_into_py(py, async move {
            client
                .grant(ttl, lease_id)
                .await
                .map(LeaseGrantResponse::new)
        })
    }

    /// Revoke the lease: every key attached to it is deleted. A lease
    /// that is already gone raises `EtcdLeaseExpired`.
    #[gen_stub(override_return_type(
        type_repr = "typing.Awaitable[LeaseRevokeResponse]",
        imports = ("typing"),
    ))]
    fn revoke<'py>(&self, py: Python<'py>, id: i64) -> PyResult<Bound<'py, PyAny>> {
        let client = self.core.clone();
        future_into_py(py, async move {
            client.revoke(id).await.map(LeaseRevokeResponse::new)
        })
    }

    /// Read the lease's remaining `ttl`, the `granted_ttl` and — with
    /// `keys=True` — the attached `keys`. `None` when the lease is gone.
    #[pyo3(signature = (id, *, keys=false))]
    #[gen_stub(override_return_type(
        type_repr = "typing.Awaitable[typing.Optional[LeaseTimeToLiveResponse]]",
        imports = ("typing"),
    ))]
    fn time_to_live<'py>(
        &self,
        py: Python<'py>,
        id: i64,
        keys: bool,
    ) -> PyResult<Bound<'py, PyAny>> {
        let client = self.core.clone();
        future_into_py(py, async move {
            client
                .time_to_live(id, keys)
                .await
                .map(|response| response.map(LeaseTimeToLiveResponse::new))
        })
    }

    /// The identifiers of every lease alive on etcd.
    #[gen_stub(override_return_type(
        type_repr = "typing.Awaitable[builtins.list[builtins.int]]",
        imports = ("typing", "builtins"),
    ))]
    fn leases<'py>(&self, py: Python<'py>) -> PyResult<Bound<'py, PyAny>> {
        let client = self.core.clone();
        future_into_py(py, async move { client.leases().await })
    }

    /// Renew the lease once: the remaining time is back at the granted
    /// TTL. A gone lease raises `EtcdLeaseExpired`.
    #[gen_stub(override_return_type(
        type_repr = "typing.Awaitable[LeaseKeepAliveResponse]",
        imports = ("typing"),
    ))]
    fn refresh<'py>(&self, py: Python<'py>, id: i64) -> PyResult<Bound<'py, PyAny>> {
        let client = self.core.clone();
        future_into_py(py, async move {
            client.refresh(id).await.map(LeaseKeepAliveResponse::new)
        })
    }

    /// Open a renewal stream: returns only after etcd confirmed a renewal;
    /// a Rust task renews every `interval` seconds — by default a third of
    /// the TTL — without touching Python. Closing the stream (or dropping
    /// the last reference) stops the renewal; a lost lease ends the stream
    /// with `EtcdLeaseExpired`, a lost connection with `EtcdUnavailable`.
    #[pyo3(signature = (id, *, interval=None))]
    #[gen_stub(override_return_type(
        type_repr = "typing.Awaitable[AsyncKeepAliveStream]",
        imports = ("typing"),
    ))]
    fn keep_alive<'py>(
        &self,
        py: Python<'py>,
        id: i64,
        interval: Option<f64>,
    ) -> PyResult<Bound<'py, PyAny>> {
        let client = self.core.clone();
        future_into_py(py, async move {
            client
                .keep_alive(id, interval)
                .await
                .map(AsyncKeepAliveStream::from_core)
        })
    }
}

/// Lease operations of the synchronous client.
#[gen_stub_pyclass]
#[pyclass]
pub(crate) struct Lease {
    core: Arc<CoreClient>,
}

impl Lease {
    pub(crate) fn new(core: Arc<CoreClient>) -> Self {
        Self { core }
    }
}

#[gen_stub_pymethods]
#[pymethods]
impl Lease {
    /// Grant a lease with the same arguments as the async grant.
    #[pyo3(signature = (ttl, *, lease_id=0))]
    fn grant(&self, py: Python<'_>, ttl: i64, lease_id: i64) -> PyResult<LeaseGrantResponse> {
        let client = self.core.clone();
        block_on_detached(py, async move {
            client
                .grant(ttl, lease_id)
                .await
                .map(LeaseGrantResponse::new)
        })
    }

    /// Revoke with the same arguments as the async revoke.
    fn revoke(&self, py: Python<'_>, id: i64) -> PyResult<LeaseRevokeResponse> {
        let client = self.core.clone();
        block_on_detached(py, async move {
            client.revoke(id).await.map(LeaseRevokeResponse::new)
        })
    }

    /// Read the state with the same arguments as the async query.
    #[pyo3(signature = (id, *, keys=false))]
    fn time_to_live(
        &self,
        py: Python<'_>,
        id: i64,
        keys: bool,
    ) -> PyResult<Option<LeaseTimeToLiveResponse>> {
        let client = self.core.clone();
        block_on_detached(py, async move {
            client
                .time_to_live(id, keys)
                .await
                .map(|response| response.map(LeaseTimeToLiveResponse::new))
        })
    }

    /// List the leases with the same result as the async listing.
    fn leases(&self, py: Python<'_>) -> PyResult<Vec<i64>> {
        let client = self.core.clone();
        block_on_detached(py, async move { client.leases().await })
    }

    /// Renew once with the same arguments as the async refresh.
    fn refresh(&self, py: Python<'_>, id: i64) -> PyResult<LeaseKeepAliveResponse> {
        let client = self.core.clone();
        block_on_detached(py, async move {
            client.refresh(id).await.map(LeaseKeepAliveResponse::new)
        })
    }

    /// Open a renewal stream with the same arguments as the async call.
    #[pyo3(signature = (id, *, interval=None))]
    fn keep_alive(
        &self,
        py: Python<'_>,
        id: i64,
        interval: Option<f64>,
    ) -> PyResult<KeepAliveStream> {
        let client = self.core.clone();
        block_on_detached(py, async move {
            client
                .keep_alive(id, interval)
                .await
                .map(KeepAliveStream::from_core)
        })
    }
}

/// One buffer check for the Python slow path (`etcd3_rpy._watch`): a
/// renewal, or `None` for "still empty" — ends and errors raise.
/// Deliberately out of the stubs: it belongs to the internal slow path.
#[pyfunction]
fn _lease_take<'py>(
    py: Python<'py>,
    stream: &'py AsyncKeepAliveStream,
) -> PyResult<Option<Bound<'py, LeaseKeepAliveResponse>>> {
    stream.take(py)
}

/// The wake-up awaitable for the Python slow path: one bridge crossing
/// that resolves when the renewal task reports fresh data or termination.
#[pyfunction]
fn _lease_wake<'py>(py: Python<'py>, stream: &AsyncKeepAliveStream) -> PyResult<Bound<'py, PyAny>> {
    let inner = stream.inner.clone();
    future_into_py(py, async move {
        inner.wait_wake().await;
        Ok(())
    })
}

/// Register the module's classes.
pub(crate) fn register(module: &Bound<'_, PyModule>) -> PyResult<()> {
    module.add_class::<LeaseGrantResponse>()?;
    module.add_class::<LeaseRevokeResponse>()?;
    module.add_class::<LeaseTimeToLiveResponse>()?;
    module.add_class::<LeaseKeepAliveResponse>()?;
    module.add_class::<AsyncKeepAliveStream>()?;
    module.add_class::<KeepAliveStream>()?;
    module.add_class::<AsyncLease>()?;
    module.add_class::<Lease>()?;
    module.add_function(wrap_pyfunction!(_lease_take, module)?)?;
    module.add_function(wrap_pyfunction!(_lease_wake, module)?)?;
    Ok(())
}
