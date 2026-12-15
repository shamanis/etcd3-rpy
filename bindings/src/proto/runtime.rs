//! The two runtimes of the prototype: the lazy shared runtime configured
//! for `pyo3-async-runtimes`, and the dedicated sync runtime.

use std::sync::OnceLock;

use pyo3::prelude::*;
use tokio::runtime::Runtime;

/// Configure the runtime owned by `pyo3-async-runtimes` before its first
/// use. The runtime itself is created lazily by the crate on first use;
/// without this call its threads would keep the crate's default names.
/// Must run at module import: once the crate runtime exists, the builder
/// is ignored.
pub fn configure_async_runtime() {
    let mut builder = tokio::runtime::Builder::new_multi_thread();
    builder.enable_all().thread_name("etcd3-rpy-async");
    pyo3_async_runtimes::tokio::init(builder);
}

static SYNC_RUNTIME: OnceLock<std::result::Result<Runtime, String>> = OnceLock::new();

/// The dedicated sync runtime, created on first use.
pub fn sync_runtime() -> PyResult<&'static Runtime> {
    match SYNC_RUNTIME.get_or_init(|| {
        tokio::runtime::Builder::new_multi_thread()
            .enable_all()
            .thread_name("etcd3-rpy-sync")
            .build()
            .map_err(|err| err.to_string())
    }) {
        Ok(runtime) => Ok(runtime),
        Err(message) => Err(crate::proto::error::ProtoError::new_err(format!(
            "failed to build the sync runtime: {message}"
        ))),
    }
}

/// Run a future to completion on the sync runtime with the GIL released
/// for the whole call.
pub(crate) fn block_on_detached<T, F>(py: Python<'_>, fut: F) -> PyResult<T>
where
    F: std::future::Future<Output = T> + Send,
    T: Send,
{
    let runtime = sync_runtime()?;
    Ok(py.detach(move || runtime.block_on(fut)))
}
