//! The single seam every async entry point crosses: make the runtime ready,
//! hand the future to the bridge crate, and keep every failure inside the
//! library's exceptions.

use etcd3_rpy_core::error::Error as CoreError;
use pyo3::conversion::IntoPyObject;
use pyo3::prelude::*;

use crate::exceptions;
use crate::runtime::ensure_runtime_ready;

/// Hand a core future to the bridge.
///
/// The future runs on the library runtime; the returned awaitable resolves
/// on the caller's asyncio loop, which must exist at call time. Errors are
/// mapped when the future completes, off the caller's thread: the
/// conversion takes the GIL for the moment it takes to build the exception.
pub(crate) fn future_into_py<F, T>(py: Python<'_>, fut: F) -> PyResult<Bound<'_, PyAny>>
where
    F: std::future::Future<Output = Result<T, CoreError>> + Send + 'static,
    T: for<'any> IntoPyObject<'any> + Send + 'static,
{
    ensure_runtime_ready()?;
    let future = async move {
        fut.await
            .map_err(|err| Python::attach(|py| exceptions::map_error(py, err)))
    };
    match pyo3_async_runtimes::tokio::future_into_py(py, future) {
        Ok(awaitable) => Ok(awaitable),
        // Calling outside an asyncio loop surfaces as the crate's runtime
        // error; re-raise it as a library error with a hint.
        Err(err) if is_missing_loop(&err) => Err(exceptions::runtime_error(
            py,
            format!("{err}; async methods must be awaited inside an asyncio event loop"),
        )),
        Err(err) => Err(err),
    }
}

/// True when the error means "there is no asyncio loop on this thread".
fn is_missing_loop(err: &PyErr) -> bool {
    let text = err.to_string();
    text.contains("no running event loop") || text.contains("There is no current event loop")
}
