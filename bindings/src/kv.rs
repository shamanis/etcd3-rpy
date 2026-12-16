//! The KV sub-API: puts with options, point and ranged reads, deletions
//! and history compaction — async and sync.

use std::sync::Arc;

use etcd3_rpy_core::client::Client as CoreClient;
use etcd3_rpy_core::kv::{
    CompactionOptions as CoreCompactionOptions, DeleteOptions as CoreDeleteOptions,
    GetOptions as CoreGetOptions, PutOptions as CorePutOptions, SortOrder, SortTarget,
};
use pyo3::prelude::*;
use pyo3_stub_gen::derive::{gen_stub_pyclass, gen_stub_pyfunction, gen_stub_pymethods};

use crate::bridge::future_into_py;
use crate::convert::Bytes;
use crate::exceptions;
use crate::runtime::block_on_detached;
use crate::txn::{Compare, TxnOp, TxnResponse, txn_from_parts};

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

impl ResponseHeader {
    pub(crate) fn new(inner: etcd3_rpy_core::model::ResponseHeader) -> Self {
        Self { inner }
    }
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

    /// The pair as it was before the put, when the request asked for it.
    #[getter]
    fn prev_kv(&self) -> Option<KeyValue> {
        self.inner.prev_kv.clone().map(KeyValue::new)
    }

    fn __eq__(&self, other: &Bound<'_, PyAny>) -> bool {
        match other.extract::<pyo3::PyRef<'_, PutResponse>>() {
            Ok(other) => self.inner == other.inner,
            Err(_) => false,
        }
    }

    fn __repr__(&self) -> String {
        format!(
            "PutResponse(header={:?}, prev_kv={})",
            self.inner.header,
            self.inner
                .prev_kv
                .as_ref()
                .map(|kv| String::from_utf8_lossy(&kv.key).into_owned())
                .unwrap_or_else(|| "None".to_string()),
        )
    }
}

/// The response to a ranged read.
#[gen_stub_pyclass]
#[pyclass]
#[derive(Clone)]
pub(crate) struct GetResponse {
    inner: etcd3_rpy_core::model::GetResponse,
}

impl GetResponse {
    pub(crate) fn new(inner: etcd3_rpy_core::model::GetResponse) -> Self {
        Self { inner }
    }
}

#[gen_stub_pymethods]
#[pymethods]
impl GetResponse {
    #[getter]
    fn header(&self) -> ResponseHeader {
        ResponseHeader {
            inner: self.inner.header,
        }
    }

    /// The pairs matched by the read, in key order.
    #[getter]
    fn kvs(&self) -> Vec<KeyValue> {
        self.inner
            .kvs
            .clone()
            .into_iter()
            .map(KeyValue::new)
            .collect()
    }

    /// The number of keys in the range; independent of `limit` and the
    /// revision filters.
    #[getter]
    fn count(&self) -> i64 {
        self.inner.count
    }

    /// Keys remain in the range beyond the returned page.
    #[getter]
    fn more(&self) -> bool {
        self.inner.more
    }

    fn __eq__(&self, other: &Bound<'_, PyAny>) -> bool {
        match other.extract::<pyo3::PyRef<'_, GetResponse>>() {
            Ok(other) => self.inner == other.inner,
            Err(_) => false,
        }
    }

    fn __repr__(&self) -> String {
        format!(
            "GetResponse(kvs={}, count={}, more={}, header={:?})",
            self.inner.kvs.len(),
            self.inner.count,
            self.inner.more,
            self.inner.header,
        )
    }
}

/// The response to a delete.
#[gen_stub_pyclass]
#[pyclass]
#[derive(Clone)]
pub(crate) struct DeleteResponse {
    inner: etcd3_rpy_core::model::DeleteResponse,
}

impl DeleteResponse {
    pub(crate) fn new(inner: etcd3_rpy_core::model::DeleteResponse) -> Self {
        Self { inner }
    }
}

#[gen_stub_pymethods]
#[pymethods]
impl DeleteResponse {
    #[getter]
    fn header(&self) -> ResponseHeader {
        ResponseHeader {
            inner: self.inner.header,
        }
    }

    /// The number of keys the delete removed.
    #[getter]
    fn deleted(&self) -> i64 {
        self.inner.deleted
    }

    /// The removed pairs, when the request asked for them.
    #[getter]
    fn prev_kvs(&self) -> Vec<KeyValue> {
        self.inner
            .prev_kvs
            .clone()
            .into_iter()
            .map(KeyValue::new)
            .collect()
    }

    fn __eq__(&self, other: &Bound<'_, PyAny>) -> bool {
        match other.extract::<pyo3::PyRef<'_, DeleteResponse>>() {
            Ok(other) => self.inner == other.inner,
            Err(_) => false,
        }
    }

    fn __repr__(&self) -> String {
        format!(
            "DeleteResponse(deleted={}, prev_kvs={}, header={:?})",
            self.inner.deleted,
            self.inner.prev_kvs.len(),
            self.inner.header,
        )
    }
}

/// The response to a compaction.
#[gen_stub_pyclass]
#[pyclass]
#[derive(Clone)]
pub(crate) struct CompactionResponse {
    inner: etcd3_rpy_core::model::CompactionResponse,
}

impl CompactionResponse {
    pub(crate) fn new(inner: etcd3_rpy_core::model::CompactionResponse) -> Self {
        Self { inner }
    }
}

#[gen_stub_pymethods]
#[pymethods]
impl CompactionResponse {
    #[getter]
    fn header(&self) -> ResponseHeader {
        ResponseHeader {
            inner: self.inner.header,
        }
    }

    fn __eq__(&self, other: &Bound<'_, PyAny>) -> bool {
        match other.extract::<pyo3::PyRef<'_, CompactionResponse>>() {
            Ok(other) => self.inner == other.inner,
            Err(_) => false,
        }
    }

    fn __repr__(&self) -> String {
        format!("CompactionResponse(header={:?})", self.inner.header)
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

/// The keyword options of a put, as Python passes them.
pub(crate) fn put_options_from(
    lease: i64,
    prev_kv: bool,
    ignore_value: bool,
    ignore_lease: bool,
) -> CorePutOptions {
    CorePutOptions {
        lease,
        prev_kv,
        ignore_value,
        ignore_lease,
    }
}

/// The keyword options of a read, as Python passes them. The sort names
/// are parsed here so an unknown name fails before anything is sent.
#[allow(clippy::too_many_arguments)] // mirrors the Python keyword surface
pub(crate) fn get_options_from(
    range_end: Option<Bytes>,
    prefix: bool,
    limit: Option<i64>,
    revision: Option<i64>,
    sort_order: &str,
    sort_target: &str,
    serializable: bool,
    keys_only: bool,
    count_only: bool,
    min_mod_revision: Option<i64>,
    max_mod_revision: Option<i64>,
    min_create_revision: Option<i64>,
    max_create_revision: Option<i64>,
) -> Result<CoreGetOptions, etcd3_rpy_core::error::Error> {
    Ok(CoreGetOptions {
        range_end: range_end.map(|bytes| bytes.0),
        prefix,
        limit,
        revision,
        sort_order: SortOrder::parse(sort_order)?,
        sort_target: SortTarget::parse(sort_target)?,
        serializable,
        keys_only,
        count_only,
        min_mod_revision,
        max_mod_revision,
        min_create_revision,
        max_create_revision,
    })
}

/// The keyword options of a delete, as Python passes them.
pub(crate) fn delete_options_from(
    range_end: Option<Bytes>,
    prefix: bool,
    prev_kv: bool,
) -> CoreDeleteOptions {
    CoreDeleteOptions {
        range_end: range_end.map(|bytes| bytes.0),
        prefix,
        prev_kv,
    }
}

#[gen_stub_pymethods]
#[pymethods]
impl AsyncKv {
    /// Store a key-value pair.
    ///
    /// Options are keyword-only: `lease` (0 keeps the key lease-free),
    /// `prev_kv` (the response carries the pair as it was), `ignore_value`
    /// (keep the stored value; `value` must be empty) and `ignore_lease`
    /// (keep the stored lease; `lease` must be 0).
    #[allow(clippy::too_many_arguments)] // mirrors the Python keyword surface
    #[pyo3(signature = (key, value, *, lease=0, prev_kv=false, ignore_value=false,
                        ignore_lease=false))]
    #[gen_stub(override_return_type(
        type_repr = "typing.Awaitable[PutResponse]",
        imports = ("typing"),
    ))]
    fn put<'py>(
        &self,
        py: Python<'py>,
        key: Bytes,
        value: Bytes,
        lease: i64,
        prev_kv: bool,
        ignore_value: bool,
        ignore_lease: bool,
    ) -> PyResult<Bound<'py, PyAny>> {
        let client = self.core.clone();
        let options = put_options_from(lease, prev_kv, ignore_value, ignore_lease);
        future_into_py(py, async move {
            client
                .put(key.0, value.0, options)
                .await
                .map(PutResponse::new)
        })
    }

    /// Read one key; `None` when it does not exist.
    ///
    /// Options are keyword-only: `revision` (the state as of this
    /// revision) and `serializable` (a possibly stale local read).
    #[pyo3(signature = (key, *, revision=None, serializable=false))]
    #[gen_stub(override_return_type(
        type_repr = "typing.Awaitable[typing.Optional[KeyValue]]",
        imports = ("typing"),
    ))]
    fn get<'py>(
        &self,
        py: Python<'py>,
        key: Bytes,
        #[gen_stub(override_type(
            type_repr = "typing.Optional[builtins.int]",
            imports = ("typing", "builtins"),
        ))]
        revision: Option<i64>,
        serializable: bool,
    ) -> PyResult<Bound<'py, PyAny>> {
        let client = self.core.clone();
        let options = CoreGetOptions {
            revision,
            serializable,
            ..CoreGetOptions::default()
        };
        future_into_py(py, async move {
            client
                .get(key.0, options)
                .await
                .map(|kv| kv.map(KeyValue::new))
        })
    }

    /// Read a range of keys and get the matched pairs, their total count
    /// and whether more remain.
    ///
    /// The selectors are the watch's: one key, `range_end` (half-open
    /// `[key, range_end)`, the zero byte for all keys from the key) or
    /// `prefix`. Options are keyword-only.
    // The flat argument list mirrors the Python keyword surface, which the
    // pyo3 signature builds one argument at a time.
    #[allow(clippy::too_many_arguments)]
    #[pyo3(signature = (key, *, range_end=None, prefix=false, limit=None, revision=None,
                        sort_order="NONE", sort_target="KEY", serializable=false,
                        keys_only=false, count_only=false, min_mod_revision=None,
                        max_mod_revision=None, min_create_revision=None,
                        max_create_revision=None))]
    #[gen_stub(override_return_type(
        type_repr = "typing.Awaitable[GetResponse]",
        imports = ("typing"),
    ))]
    fn get_range<'py>(
        &self,
        py: Python<'py>,
        key: Bytes,
        #[gen_stub(override_type(
            type_repr = "typing.Optional[builtins.bytes]",
            imports = ("typing", "builtins"),
        ))]
        range_end: Option<Bytes>,
        prefix: bool,
        #[gen_stub(override_type(
            type_repr = "typing.Optional[builtins.int]",
            imports = ("typing", "builtins"),
        ))]
        limit: Option<i64>,
        #[gen_stub(override_type(
            type_repr = "typing.Optional[builtins.int]",
            imports = ("typing", "builtins"),
        ))]
        revision: Option<i64>,
        #[gen_stub(override_type(
            type_repr = "typing.Literal['NONE', 'ASCEND', 'DESCEND']",
            imports = ("typing"),
        ))]
        sort_order: &str,
        #[gen_stub(override_type(
            type_repr = "typing.Literal['KEY', 'VERSION', 'CREATE', 'MOD', 'VALUE']",
            imports = ("typing"),
        ))]
        sort_target: &str,
        serializable: bool,
        keys_only: bool,
        count_only: bool,
        #[gen_stub(override_type(
            type_repr = "typing.Optional[builtins.int]",
            imports = ("typing", "builtins"),
        ))]
        min_mod_revision: Option<i64>,
        #[gen_stub(override_type(
            type_repr = "typing.Optional[builtins.int]",
            imports = ("typing", "builtins"),
        ))]
        max_mod_revision: Option<i64>,
        #[gen_stub(override_type(
            type_repr = "typing.Optional[builtins.int]",
            imports = ("typing", "builtins"),
        ))]
        min_create_revision: Option<i64>,
        #[gen_stub(override_type(
            type_repr = "typing.Optional[builtins.int]",
            imports = ("typing", "builtins"),
        ))]
        max_create_revision: Option<i64>,
    ) -> PyResult<Bound<'py, PyAny>> {
        let client = self.core.clone();
        let options = get_options_from(
            range_end,
            prefix,
            limit,
            revision,
            sort_order,
            sort_target,
            serializable,
            keys_only,
            count_only,
            min_mod_revision,
            max_mod_revision,
            min_create_revision,
            max_create_revision,
        );
        future_into_py(py, async move {
            let response = client.get_range(key.0, options?).await?;
            Ok(GetResponse::new(response))
        })
    }

    /// Delete one key or a range of keys with the same selectors as a
    /// read; `prev_kv=True` returns the removed pairs.
    #[pyo3(signature = (key, *, range_end=None, prefix=false, prev_kv=false))]
    #[gen_stub(override_return_type(
        type_repr = "typing.Awaitable[DeleteResponse]",
        imports = ("typing"),
    ))]
    fn delete<'py>(
        &self,
        py: Python<'py>,
        key: Bytes,
        #[gen_stub(override_type(
            type_repr = "typing.Optional[builtins.bytes]",
            imports = ("typing", "builtins"),
        ))]
        range_end: Option<Bytes>,
        prefix: bool,
        prev_kv: bool,
    ) -> PyResult<Bound<'py, PyAny>> {
        let client = self.core.clone();
        let options = delete_options_from(range_end, prefix, prev_kv);
        future_into_py(py, async move {
            client.delete(key.0, options).await.map(DeleteResponse::new)
        })
    }

    /// Compact the event history up to the revision (inclusive);
    /// `physical=True` waits until etcd has removed the entries.
    #[pyo3(signature = (revision, *, physical=false))]
    #[gen_stub(override_return_type(
        type_repr = "typing.Awaitable[CompactionResponse]",
        imports = ("typing"),
    ))]
    fn compact<'py>(
        &self,
        py: Python<'py>,
        revision: i64,
        physical: bool,
    ) -> PyResult<Bound<'py, PyAny>> {
        let client = self.core.clone();
        let options = CoreCompactionOptions { physical };
        future_into_py(py, async move {
            client
                .compact(revision, options)
                .await
                .map(CompactionResponse::new)
        })
    }

    /// Run one transaction: `compare`, `success` and `failure` are lists
    /// of `Compare` and `TxnOp` objects. Every comparison must hold for
    /// the `success` list to apply, otherwise the `failure` list applies;
    /// the branch runs atomically, all of it or none of it.
    #[pyo3(signature = (*, compare=None, success=None, failure=None))]
    #[gen_stub(override_return_type(
        type_repr = "typing.Awaitable[TxnResponse]",
        imports = ("typing"),
    ))]
    fn txn<'py>(
        &self,
        py: Python<'py>,
        compare: Option<Vec<pyo3::PyRef<'py, Compare>>>,
        success: Option<Vec<pyo3::PyRef<'py, TxnOp>>>,
        failure: Option<Vec<pyo3::PyRef<'py, TxnOp>>>,
    ) -> PyResult<Bound<'py, PyAny>> {
        let client = self.core.clone();
        let txn = txn_from_parts(
            compare.unwrap_or_default(),
            success.unwrap_or_default(),
            failure.unwrap_or_default(),
        );
        future_into_py(
            py,
            async move { client.txn(txn).await.map(TxnResponse::new) },
        )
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
    /// Store a key-value pair with the same options as the async put.
    #[allow(clippy::too_many_arguments)] // mirrors the Python keyword surface
    #[pyo3(signature = (key, value, *, lease=0, prev_kv=false, ignore_value=false,
                        ignore_lease=false))]
    fn put(
        &self,
        py: Python<'_>,
        key: Bytes,
        value: Bytes,
        lease: i64,
        prev_kv: bool,
        ignore_value: bool,
        ignore_lease: bool,
    ) -> PyResult<PutResponse> {
        let client = self.core.clone();
        let options = put_options_from(lease, prev_kv, ignore_value, ignore_lease);
        block_on_detached(py, async move {
            client
                .put(key.0, value.0, options)
                .await
                .map(PutResponse::new)
        })
    }

    /// Read one key with the same options as the async get.
    #[pyo3(signature = (key, *, revision=None, serializable=false))]
    fn get(
        &self,
        py: Python<'_>,
        key: Bytes,
        revision: Option<i64>,
        serializable: bool,
    ) -> PyResult<Option<KeyValue>> {
        let client = self.core.clone();
        let options = CoreGetOptions {
            revision,
            serializable,
            ..CoreGetOptions::default()
        };
        block_on_detached(py, async move {
            client
                .get(key.0, options)
                .await
                .map(|kv| kv.map(KeyValue::new))
        })
    }

    /// Read a range of keys with the same options as the async read.
    #[allow(clippy::too_many_arguments)] // mirrors the Python keyword surface
    #[pyo3(signature = (key, *, range_end=None, prefix=false, limit=None, revision=None,
                        sort_order="NONE", sort_target="KEY", serializable=false,
                        keys_only=false, count_only=false, min_mod_revision=None,
                        max_mod_revision=None, min_create_revision=None,
                        max_create_revision=None))]
    fn get_range(
        &self,
        py: Python<'_>,
        key: Bytes,
        range_end: Option<Bytes>,
        prefix: bool,
        limit: Option<i64>,
        revision: Option<i64>,
        #[gen_stub(override_type(
            type_repr = "typing.Literal['NONE', 'ASCEND', 'DESCEND']",
            imports = ("typing"),
        ))]
        sort_order: &str,
        #[gen_stub(override_type(
            type_repr = "typing.Literal['KEY', 'VERSION', 'CREATE', 'MOD', 'VALUE']",
            imports = ("typing"),
        ))]
        sort_target: &str,
        serializable: bool,
        keys_only: bool,
        count_only: bool,
        min_mod_revision: Option<i64>,
        max_mod_revision: Option<i64>,
        min_create_revision: Option<i64>,
        max_create_revision: Option<i64>,
    ) -> PyResult<GetResponse> {
        let client = self.core.clone();
        let options = get_options_from(
            range_end,
            prefix,
            limit,
            revision,
            sort_order,
            sort_target,
            serializable,
            keys_only,
            count_only,
            min_mod_revision,
            max_mod_revision,
            min_create_revision,
            max_create_revision,
        );
        block_on_detached(py, async move {
            let response = client.get_range(key.0, options?).await?;
            Ok(GetResponse::new(response))
        })
    }

    /// Delete with the same options as the async delete.
    #[pyo3(signature = (key, *, range_end=None, prefix=false, prev_kv=false))]
    fn delete(
        &self,
        py: Python<'_>,
        key: Bytes,
        range_end: Option<Bytes>,
        prefix: bool,
        prev_kv: bool,
    ) -> PyResult<DeleteResponse> {
        let client = self.core.clone();
        let options = delete_options_from(range_end, prefix, prev_kv);
        block_on_detached(py, async move {
            client.delete(key.0, options).await.map(DeleteResponse::new)
        })
    }

    /// Compact the history with the same options as the async compaction.
    #[pyo3(signature = (revision, *, physical=false))]
    fn compact(
        &self,
        py: Python<'_>,
        revision: i64,
        physical: bool,
    ) -> PyResult<CompactionResponse> {
        let client = self.core.clone();
        let options = CoreCompactionOptions { physical };
        block_on_detached(py, async move {
            client
                .compact(revision, options)
                .await
                .map(CompactionResponse::new)
        })
    }

    /// Run one transaction with the same arguments as the async txn.
    #[pyo3(signature = (*, compare=None, success=None, failure=None))]
    fn txn(
        &self,
        py: Python<'_>,
        compare: Option<Vec<pyo3::PyRef<'_, Compare>>>,
        success: Option<Vec<pyo3::PyRef<'_, TxnOp>>>,
        failure: Option<Vec<pyo3::PyRef<'_, TxnOp>>>,
    ) -> PyResult<TxnResponse> {
        let client = self.core.clone();
        let txn = txn_from_parts(
            compare.unwrap_or_default(),
            success.unwrap_or_default(),
            failure.unwrap_or_default(),
        );
        block_on_detached(
            py,
            async move { client.txn(txn).await.map(TxnResponse::new) },
        )
    }
}

/// The end of the range covering every key with the prefix: `b"abc"`
/// gives `b"abd"`, `b"ab\xff"` gives `b"ac"`, a prefix of only `0xFF`
/// bytes gives `b"\x00"`. An empty prefix raises `EtcdInvalidArgument`.
#[gen_stub_pyfunction]
#[pyfunction]
fn prefix_range_end(py: Python<'_>, prefix: Bytes) -> PyResult<Bytes> {
    let end = etcd3_rpy_core::kv::prefix_range_end(&prefix.0)
        .map_err(|err| exceptions::map_error(py, err))?;
    Ok(Bytes(end))
}

/// Register the module's classes.
pub(crate) fn register(module: &Bound<'_, PyModule>) -> PyResult<()> {
    module.add_class::<KeyValue>()?;
    module.add_class::<ResponseHeader>()?;
    module.add_class::<PutResponse>()?;
    module.add_class::<GetResponse>()?;
    module.add_class::<DeleteResponse>()?;
    module.add_class::<CompactionResponse>()?;
    module.add_class::<AsyncKv>()?;
    module.add_class::<Kv>()?;
    module.add_function(wrap_pyfunction!(prefix_range_end, module)?)?;
    Ok(())
}
