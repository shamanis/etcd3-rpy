//! The transaction sub-API: compares, operations and the transaction
//! answer, shared by the async and the sync KV client.

use etcd3_rpy_core::error::Error as CoreError;
use etcd3_rpy_core::txn::{Compare as CoreCompare, CompareOp, Txn as CoreTxn, TxnOp as CoreTxnOp};
use pyo3::IntoPyObjectExt;
use pyo3::prelude::*;
use pyo3::types::PyType;
use pyo3_stub_gen::derive::{gen_stub_pyclass, gen_stub_pymethods};

use crate::convert::Bytes;
use crate::exceptions;
use crate::kv::{
    DeleteResponse, GetResponse, PutResponse, ResponseHeader, delete_options_from,
    get_options_from, put_options_from,
};

/// One comparison of a transaction: a key (or every key of a range)
/// against a value of one of its fields.
#[gen_stub_pyclass]
#[pyclass]
#[derive(Clone)]
pub(crate) struct Compare {
    inner: CoreCompare,
}

/// Build a compare from the parsed keyword surface of a constructor and
/// map every rejection of the core onto `EtcdInvalidArgument`.
fn compare_from(
    core: Result<CoreCompare, CoreError>,
    range_end: Option<Bytes>,
) -> PyResult<Compare> {
    let compare = core.map_err(exceptions::map_core_error)?;
    let compare = match range_end {
        Some(end) => compare
            .with_range_end(end.0)
            .map_err(exceptions::map_core_error)?,
        None => compare,
    };
    Ok(Compare { inner: compare })
}

#[gen_stub_pymethods]
#[pymethods]
impl Compare {
    /// Compare the stored value of the key, byte by byte.
    #[classmethod]
    #[pyo3(signature = (key, op, value, *, range_end=None))]
    #[gen_stub(override_return_type(type_repr = "Compare"))]
    fn value(
        _cls: &Bound<'_, PyType>,
        key: Bytes,
        #[gen_stub(override_type(
            type_repr = "typing.Literal['EQUAL', 'NOT_EQUAL', 'GREATER', 'LESS']",
            imports = ("typing"),
        ))]
        op: &str,
        value: Bytes,
        #[gen_stub(override_type(
            type_repr = "typing.Optional[builtins.bytes]",
            imports = ("typing", "builtins"),
        ))]
        range_end: Option<Bytes>,
    ) -> PyResult<Compare> {
        let op = CompareOp::parse(op).map_err(exceptions::map_core_error)?;
        compare_from(CoreCompare::value(key.0, op, value.0), range_end)
    }

    /// Compare the version of the key; zero for a key that does not exist.
    #[classmethod]
    #[pyo3(signature = (key, op, version, *, range_end=None))]
    #[gen_stub(override_return_type(type_repr = "Compare"))]
    fn version(
        _cls: &Bound<'_, PyType>,
        key: Bytes,
        #[gen_stub(override_type(
            type_repr = "typing.Literal['EQUAL', 'NOT_EQUAL', 'GREATER', 'LESS']",
            imports = ("typing"),
        ))]
        op: &str,
        version: i64,
        #[gen_stub(override_type(
            type_repr = "typing.Optional[builtins.bytes]",
            imports = ("typing", "builtins"),
        ))]
        range_end: Option<Bytes>,
    ) -> PyResult<Compare> {
        let op = CompareOp::parse(op).map_err(exceptions::map_core_error)?;
        compare_from(CoreCompare::version(key.0, op, version), range_end)
    }

    /// Compare the revision that created the key; zero for a key that does
    /// not exist.
    #[classmethod]
    #[pyo3(signature = (key, op, revision, *, range_end=None))]
    #[gen_stub(override_return_type(type_repr = "Compare"))]
    fn create_revision(
        _cls: &Bound<'_, PyType>,
        key: Bytes,
        #[gen_stub(override_type(
            type_repr = "typing.Literal['EQUAL', 'NOT_EQUAL', 'GREATER', 'LESS']",
            imports = ("typing"),
        ))]
        op: &str,
        revision: i64,
        #[gen_stub(override_type(
            type_repr = "typing.Optional[builtins.bytes]",
            imports = ("typing", "builtins"),
        ))]
        range_end: Option<Bytes>,
    ) -> PyResult<Compare> {
        let op = CompareOp::parse(op).map_err(exceptions::map_core_error)?;
        compare_from(CoreCompare::create_revision(key.0, op, revision), range_end)
    }

    /// Compare the revision that last modified the key; zero for a key
    /// that does not exist.
    #[classmethod]
    #[pyo3(signature = (key, op, revision, *, range_end=None))]
    #[gen_stub(override_return_type(type_repr = "Compare"))]
    fn mod_revision(
        _cls: &Bound<'_, PyType>,
        key: Bytes,
        #[gen_stub(override_type(
            type_repr = "typing.Literal['EQUAL', 'NOT_EQUAL', 'GREATER', 'LESS']",
            imports = ("typing"),
        ))]
        op: &str,
        revision: i64,
        #[gen_stub(override_type(
            type_repr = "typing.Optional[builtins.bytes]",
            imports = ("typing", "builtins"),
        ))]
        range_end: Option<Bytes>,
    ) -> PyResult<Compare> {
        let op = CompareOp::parse(op).map_err(exceptions::map_core_error)?;
        compare_from(CoreCompare::mod_revision(key.0, op, revision), range_end)
    }

    /// Compare the lease the key is attached to; zero when the key is
    /// lease-free or does not exist.
    #[classmethod]
    #[pyo3(signature = (key, op, lease, *, range_end=None))]
    #[gen_stub(override_return_type(type_repr = "Compare"))]
    fn lease(
        _cls: &Bound<'_, PyType>,
        key: Bytes,
        #[gen_stub(override_type(
            type_repr = "typing.Literal['EQUAL', 'NOT_EQUAL', 'GREATER', 'LESS']",
            imports = ("typing"),
        ))]
        op: &str,
        lease: i64,
        #[gen_stub(override_type(
            type_repr = "typing.Optional[builtins.bytes]",
            imports = ("typing", "builtins"),
        ))]
        range_end: Option<Bytes>,
    ) -> PyResult<Compare> {
        let op = CompareOp::parse(op).map_err(exceptions::map_core_error)?;
        compare_from(CoreCompare::lease(key.0, op, lease), range_end)
    }

    fn __eq__(&self, other: &Bound<'_, PyAny>) -> bool {
        match other.extract::<pyo3::PyRef<'_, Compare>>() {
            Ok(other) => self.inner == other.inner,
            Err(_) => false,
        }
    }

    fn __repr__(&self) -> String {
        format!("Compare({})", self.inner)
    }
}

/// One operation inside a transaction branch: the same options as the
/// top-level KV operations, or a nested transaction.
#[gen_stub_pyclass]
#[pyclass]
#[derive(Clone)]
pub(crate) struct TxnOp {
    inner: CoreTxnOp,
}

impl TxnOp {
    pub(crate) fn new(inner: CoreTxnOp) -> Self {
        Self { inner }
    }
}

#[gen_stub_pymethods]
#[pymethods]
impl TxnOp {
    /// A put with the same options as the top-level put.
    #[classmethod]
    #[allow(clippy::too_many_arguments)] // mirrors the Python keyword surface
    #[pyo3(signature = (key, value, *, lease=0, prev_kv=false, ignore_value=false,
                        ignore_lease=false))]
    #[gen_stub(override_return_type(type_repr = "TxnOp"))]
    fn put(
        _cls: &Bound<'_, PyType>,
        key: Bytes,
        value: Bytes,
        lease: i64,
        prev_kv: bool,
        ignore_value: bool,
        ignore_lease: bool,
    ) -> PyResult<TxnOp> {
        let options = put_options_from(lease, prev_kv, ignore_value, ignore_lease);
        CoreTxnOp::put(key.0, value.0, options)
            .map(TxnOp::new)
            .map_err(exceptions::map_core_error)
    }

    /// A read that always answers with the full ranged-read response, with
    /// the same options as the top-level `get_range`.
    #[classmethod]
    #[allow(clippy::too_many_arguments)] // mirrors the Python keyword surface
    #[pyo3(signature = (key, *, range_end=None, prefix=false, limit=None, revision=None,
                        sort_order="NONE", sort_target="KEY", serializable=false,
                        keys_only=false, count_only=false, min_mod_revision=None,
                        max_mod_revision=None, min_create_revision=None,
                        max_create_revision=None))]
    #[gen_stub(override_return_type(type_repr = "TxnOp"))]
    fn get(
        _cls: &Bound<'_, PyType>,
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
    ) -> PyResult<TxnOp> {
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
        )
        .map_err(exceptions::map_core_error)?;
        CoreTxnOp::get(key.0, options)
            .map(TxnOp::new)
            .map_err(exceptions::map_core_error)
    }

    /// A delete with the same options as the top-level delete.
    #[classmethod]
    #[pyo3(signature = (key, *, range_end=None, prefix=false, prev_kv=false))]
    #[gen_stub(override_return_type(type_repr = "TxnOp"))]
    fn delete(
        _cls: &Bound<'_, PyType>,
        key: Bytes,
        #[gen_stub(override_type(
            type_repr = "typing.Optional[builtins.bytes]",
            imports = ("typing", "builtins"),
        ))]
        range_end: Option<Bytes>,
        prefix: bool,
        prev_kv: bool,
    ) -> PyResult<TxnOp> {
        let options = delete_options_from(range_end, prefix, prev_kv);
        CoreTxnOp::delete(key.0, options)
            .map(TxnOp::new)
            .map_err(exceptions::map_core_error)
    }

    /// A nested transaction with its own comparisons and branches; at most
    /// 32 levels of nesting.
    #[classmethod]
    #[pyo3(signature = (*, compare=None, success=None, failure=None))]
    #[gen_stub(override_return_type(type_repr = "TxnOp"))]
    fn txn(
        _cls: &Bound<'_, PyType>,
        compare: Option<Vec<pyo3::PyRef<'_, Compare>>>,
        success: Option<Vec<pyo3::PyRef<'_, TxnOp>>>,
        failure: Option<Vec<pyo3::PyRef<'_, TxnOp>>>,
    ) -> PyResult<TxnOp> {
        let inner = CoreTxn {
            compare: compare
                .unwrap_or_default()
                .iter()
                .map(|item| item.inner.clone())
                .collect(),
            success: success
                .unwrap_or_default()
                .iter()
                .map(|item| item.inner.clone())
                .collect(),
            failure: failure
                .unwrap_or_default()
                .iter()
                .map(|item| item.inner.clone())
                .collect(),
        };
        CoreTxnOp::txn(inner)
            .map(TxnOp::new)
            .map_err(exceptions::map_core_error)
    }

    fn __eq__(&self, other: &Bound<'_, PyAny>) -> bool {
        match other.extract::<pyo3::PyRef<'_, TxnOp>>() {
            Ok(other) => self.inner == other.inner,
            Err(_) => false,
        }
    }

    fn __repr__(&self) -> String {
        match &self.inner {
            CoreTxnOp::Put { key, value, .. } => format!(
                "TxnOp.put({:?}, {:?})",
                String::from_utf8_lossy(key),
                String::from_utf8_lossy(value),
            ),
            CoreTxnOp::Get { key, .. } => {
                format!("TxnOp.get({:?})", String::from_utf8_lossy(key))
            }
            CoreTxnOp::Delete { key, .. } => {
                format!("TxnOp.delete({:?})", String::from_utf8_lossy(key))
            }
            CoreTxnOp::Txn(_) => "TxnOp.txn(...)".to_string(),
        }
    }
}

/// The answer to a transaction: whether the comparisons held, and the
/// answers of the executed branch in its order. A `succeeded` of `False`
/// means the `failure` branch ran — the transaction itself still
/// succeeded as a call.
#[gen_stub_pyclass]
#[pyclass]
#[derive(Clone)]
pub(crate) struct TxnResponse {
    inner: etcd3_rpy_core::model::TxnResponse,
}

impl TxnResponse {
    pub(crate) fn new(inner: etcd3_rpy_core::model::TxnResponse) -> Self {
        Self { inner }
    }
}

#[gen_stub_pymethods]
#[pymethods]
impl TxnResponse {
    #[getter]
    fn header(&self) -> ResponseHeader {
        ResponseHeader::new(self.inner.header)
    }

    /// Whether the comparisons held; `False` means the failure branch ran.
    #[getter]
    fn succeeded(&self) -> bool {
        self.inner.succeeded
    }

    /// The answers of the executed branch, in its order: `PutResponse`,
    /// `GetResponse`, `DeleteResponse`, or a nested `TxnResponse` on the
    /// place of a nested transaction.
    #[getter]
    #[gen_stub(override_return_type(
        type_repr = "builtins.list[PutResponse | GetResponse | DeleteResponse | TxnResponse]",
    ))]
    fn responses<'py>(&self, py: Python<'py>) -> PyResult<Vec<Py<PyAny>>> {
        use etcd3_rpy_core::model::TxnOpResponse as CoreTxnOpResponse;
        self.inner
            .responses
            .iter()
            .map(|op| match op {
                CoreTxnOpResponse::Put(put) => PutResponse::new(put.clone()).into_py_any(py),
                CoreTxnOpResponse::Get(get) => GetResponse::new(get.clone()).into_py_any(py),
                CoreTxnOpResponse::Delete(delete) => {
                    DeleteResponse::new(delete.clone()).into_py_any(py)
                }
                CoreTxnOpResponse::Txn(txn) => TxnResponse::new(txn.clone()).into_py_any(py),
            })
            .collect()
    }

    fn __eq__(&self, other: &Bound<'_, PyAny>) -> bool {
        match other.extract::<pyo3::PyRef<'_, TxnResponse>>() {
            Ok(other) => self.inner == other.inner,
            Err(_) => false,
        }
    }

    fn __repr__(&self) -> String {
        format!(
            "TxnResponse(succeeded={}, responses={})",
            self.inner.succeeded,
            self.inner.responses.len(),
        )
    }
}

/// The core transaction behind the Python keyword lists.
pub(crate) fn txn_from_parts(
    compare: Vec<pyo3::PyRef<'_, Compare>>,
    success: Vec<pyo3::PyRef<'_, TxnOp>>,
    failure: Vec<pyo3::PyRef<'_, TxnOp>>,
) -> CoreTxn {
    CoreTxn {
        compare: compare.iter().map(|item| item.inner.clone()).collect(),
        success: success.iter().map(|item| item.inner.clone()).collect(),
        failure: failure.iter().map(|item| item.inner.clone()).collect(),
    }
}

/// Register the module's classes.
pub(crate) fn register(module: &Bound<'_, PyModule>) -> PyResult<()> {
    module.add_class::<Compare>()?;
    module.add_class::<TxnOp>()?;
    module.add_class::<TxnResponse>()?;
    Ok(())
}
