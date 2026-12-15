//! The KV sub-API: `put` and a point `get`, async and sync.

use std::sync::Arc;

use etcd3_rpy_core::client::Client as CoreClient;
use pyo3::prelude::*;
use pyo3_stub_gen::derive::{gen_stub_pyclass, gen_stub_pymethods};

use crate::bridge::future_into_py;
use crate::convert::Bytes;
use crate::runtime::block_on_detached;

/// One key-value pair as stored by etcd.
#[gen_stub_pyclass]
#[pyclass]
#[derive(Clone)]
pub(crate) struct KeyValue {
    inner: etcd3_rpy_core::model::KeyValue,
}

impl KeyValue {
    pub(crate) fn new(inner: etcd3_rpy_core::model::KeyValue) -> Self {
        Self { inner }
    }
}

#[gen_stub_pymethods]
#[pymethods]
impl KeyValue {
    #[getter]
    fn key(&self) -> Bytes {
        Bytes(self.inner.key.clone())
    }

    #[getter]
    fn value(&self) -> Bytes {
        Bytes(self.inner.value.clone())
    }

    #[getter]
    fn create_revision(&self) -> i64 {
        self.inner.create_revision
    }

    #[getter]
    fn mod_revision(&self) -> i64 {
        self.inner.mod_revision
    }

    #[getter]
    fn version(&self) -> i64 {
        self.inner.version
    }

    #[getter]
    fn lease(&self) -> i64 {
        self.inner.lease
    }

    fn __eq__(&self, other: &Bound<'_, PyAny>) -> bool {
        match other.extract::<pyo3::PyRef<'_, KeyValue>>() {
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
            "KeyValue(key={:?}, value={:?}, create_revision={}, mod_revision={}, version={}, lease={})",
            String::from_utf8_lossy(&self.inner.key),
            String::from_utf8_lossy(&self.inner.value),
            self.inner.create_revision,
            self.inner.mod_revision,
            self.inner.version,
            self.inner.lease,
        )
    }
}

/// The response header etcd attaches to responses.
#[gen_stub_pyclass]
#[pyclass]
#[derive(Clone)]
pub(crate) struct ResponseHeader {
    inner: etcd3_rpy_core::model::ResponseHeader,
}

#[gen_stub_pymethods]
#[pymethods]
impl ResponseHeader {
    #[getter]
    fn cluster_id(&self) -> u64 {
        self.inner.cluster_id
    }

    #[getter]
    fn member_id(&self) -> u64 {
        self.inner.member_id
    }

    #[getter]
    fn revision(&self) -> i64 {
        self.inner.revision
    }

    #[getter]
    fn raft_term(&self) -> u64 {
        self.inner.raft_term
    }

    fn __eq__(&self, other: &Bound<'_, PyAny>) -> bool {
        match other.extract::<pyo3::PyRef<'_, ResponseHeader>>() {
            Ok(other) => self.inner == other.inner,
            Err(_) => false,
        }
    }

    fn __repr__(&self) -> String {
        format!(
            "ResponseHeader(cluster_id={}, member_id={}, revision={}, raft_term={})",
            self.inner.cluster_id, self.inner.member_id, self.inner.revision, self.inner.raft_term,
        )
    }
}

/// The response to a put.
#[gen_stub_pyclass]
#[pyclass]
#[derive(Clone)]
pub(crate) struct PutResponse {
    inner: etcd3_rpy_core::model::PutResponse,
}

impl PutResponse {
    pub(crate) fn new(inner: etcd3_rpy_core::model::PutResponse) -> Self {
        Self { inner }
    }
}

#[gen_stub_pymethods]
#[pymethods]
impl PutResponse {
    #[getter]
    fn header(&self) -> ResponseHeader {
        ResponseHeader {
            inner: self.inner.header,
        }
    }

    fn __eq__(&self, other: &Bound<'_, PyAny>) -> bool {
        match other.extract::<pyo3::PyRef<'_, PutResponse>>() {
            Ok(other) => self.inner == other.inner,
            Err(_) => false,
        }
    }

    fn __repr__(&self) -> String {
        format!("PutResponse(header={:?})", self.inner.header)
    }
}

/// Key-value operations of the async client.
#[gen_stub_pyclass]
#[pyclass]
pub(crate) struct AsyncKv {
    core: Arc<CoreClient>,
}

impl AsyncKv {
    pub(crate) fn new(core: Arc<CoreClient>) -> Self {
        Self { core }
    }
}

#[gen_stub_pymethods]
#[pymethods]
impl AsyncKv {
    /// Store a key-value pair.
    #[gen_stub(override_return_type(
        type_repr = "typing.Awaitable[PutResponse]",
        imports = ("typing"),
    ))]
    fn put<'py>(&self, py: Python<'py>, key: Bytes, value: Bytes) -> PyResult<Bound<'py, PyAny>> {
        let client = self.core.clone();
        future_into_py(py, async move {
            client.put(key.0, value.0).await.map(PutResponse::new)
        })
    }

    /// Read one key; `None` when it does not exist.
    #[gen_stub(override_return_type(
        type_repr = "typing.Awaitable[typing.Optional[KeyValue]]",
        imports = ("typing"),
    ))]
    fn get<'py>(&self, py: Python<'py>, key: Bytes) -> PyResult<Bound<'py, PyAny>> {
        let client = self.core.clone();
        future_into_py(py, async move {
            client.get(key.0).await.map(|kv| kv.map(KeyValue::new))
        })
    }
}

/// Key-value operations of the sync client.
#[gen_stub_pyclass]
#[pyclass]
pub(crate) struct Kv {
    core: Arc<CoreClient>,
}

impl Kv {
    pub(crate) fn new(core: Arc<CoreClient>) -> Self {
        Self { core }
    }
}

#[gen_stub_pymethods]
#[pymethods]
impl Kv {
    /// Store a key-value pair.
    fn put(&self, py: Python<'_>, key: Bytes, value: Bytes) -> PyResult<PutResponse> {
        let client = self.core.clone();
        block_on_detached(py, async move {
            client.put(key.0, value.0).await.map(PutResponse::new)
        })
    }

    /// Read one key; `None` when it does not exist.
    fn get(&self, py: Python<'_>, key: Bytes) -> PyResult<Option<KeyValue>> {
        let client = self.core.clone();
        block_on_detached(py, async move {
            client.get(key.0).await.map(|kv| kv.map(KeyValue::new))
        })
    }
}

/// Register the module's classes.
pub(crate) fn register(module: &Bound<'_, PyModule>) -> PyResult<()> {
    module.add_class::<KeyValue>()?;
    module.add_class::<ResponseHeader>()?;
    module.add_class::<PutResponse>()?;
    module.add_class::<AsyncKv>()?;
    module.add_class::<Kv>()?;
    Ok(())
}
