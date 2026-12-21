//! Conversions shared by the binding classes: a byte type that renders as
//! `bytes` in the stubs, and a helper to build already-resolved futures.

use etcd3_rpy_core::stream::Next as CoreNext;
use pyo3::IntoPyObjectExt;
use pyo3::exceptions::PyStopAsyncIteration;
use pyo3::intern;
use pyo3::prelude::*;
use pyo3::types::{PyAny, PyBytes};
use pyo3_stub_gen::{PyStubType, TypeInfo};

use crate::exceptions;
use crate::watch::Event;

/// Bytes accepted from Python (`bytes`, `bytearray` and other buffer
/// objects), rendered as `bytes` in the stubs. The generated type of
/// `Vec<u8>` is `list[int]`, which would lie about the contract.
#[derive(Clone, Debug)]
pub(crate) struct Bytes(pub(crate) Vec<u8>);

impl PyStubType for Bytes {
    fn type_output() -> TypeInfo {
        TypeInfo::builtin("bytes")
    }
}

impl<'py> FromPyObject<'_, 'py> for Bytes {
    type Error = PyErr;

    fn extract(obj: Borrowed<'_, 'py, PyAny>) -> Result<Self, Self::Error> {
        obj.extract::<Vec<u8>>().map(Bytes)
    }
}

impl<'py> pyo3::conversion::IntoPyObject<'py> for Bytes {
    type Target = PyBytes;
    type Output = Bound<'py, PyBytes>;
    type Error = PyErr;

    fn into_pyobject(self, py: Python<'py>) -> Result<Self::Output, Self::Error> {
        Ok(PyBytes::new(py, &self.0))
    }
}

/// etcd identifies members with positive unsigned 64-bit integers; any
/// other integer is an argument error raised before a connection is made.
/// The conversion failure of `u64::try_from` would surface as a bare
/// `TypeError`, which says nothing about the range.
pub(crate) fn member_id_of(value: i128) -> PyResult<u64> {
    u64::try_from(value).map_err(|_| {
        exceptions::map_core_error(etcd3_rpy_core::error::Error::InvalidArgument(
            "member_id must be a positive identifier fitting the unsigned 64-bit range".to_string(),
        ))
    })
}

/// Turn a finished buffer check into an already-resolved asyncio future:
/// the fast path of `__anext__` returns the event without crossing the
/// bridge. Only call this with a non-pending result.
pub(crate) fn resolved<'py>(py: Python<'py>, next: CoreNext) -> PyResult<Bound<'py, PyAny>> {
    let loop_ = py
        .import("asyncio")?
        .call_method0(intern!(py, "get_running_loop"))?;
    let future = loop_.call_method0(intern!(py, "create_future"))?;
    match next {
        CoreNext::Event(event) => {
            let value = Event::new(event).into_py_any(py)?;
            future.call_method1(intern!(py, "set_result"), (value,))?;
        }
        CoreNext::Ended(None) => {
            let exception = PyStopAsyncIteration::new_err(());
            future.call_method1(intern!(py, "set_exception"), (exception.value(py),))?;
        }
        CoreNext::Ended(Some(err)) => {
            let exception = exceptions::map_error(py, err);
            future.call_method1(intern!(py, "set_exception"), (exception.value(py),))?;
        }
        CoreNext::Pending => {
            debug_assert!(false, "resolved() is only called on finished results");
        }
    }
    Ok(future)
}

/// Turn a finished outcome into an already-resolved asyncio future: the
/// value resolves the future, an error becomes its exception. The fast
/// path of the keep-alive `__anext__`.
pub(crate) fn resolved_result<'py, T>(
    py: Python<'py>,
    result: PyResult<T>,
) -> PyResult<Bound<'py, PyAny>>
where
    T: pyo3::conversion::IntoPyObject<'py>,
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
