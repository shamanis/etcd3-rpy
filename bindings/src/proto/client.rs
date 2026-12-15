//! Request/response operations through the `pyo3-async-runtimes` bridge,
//! plus the synchronous wrapper on the dedicated runtime.

use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::Duration;

use etcd3_rpy_core::proto::etcd_client;
use pyo3::prelude::*;
use pyo3_stub_gen::derive::{gen_stub_pyclass, gen_stub_pyfunction};

use super::error::map_client_error;
use super::runtime::{block_on_detached, sync_runtime};

/// A connection to etcd shared by the prototype operations.
#[gen_stub_pyclass]
#[pyclass]
pub struct ProtoClient {
    pub(crate) client: etcd_client::Client,
}

#[pymethods]
impl ProtoClient {
    fn __repr__(&self) -> &'static str {
        "ProtoClient(<connected>)"
    }
}

/// Run a core future on the bridge, mapping the crate's error into the
/// prototype exception classes before the value reaches Python.
fn bridge<'py, F, T>(py: Python<'py>, fut: F) -> PyResult<Bound<'py, PyAny>>
where
    F: std::future::Future<Output = etcd3_rpy_core::proto::Result<T>> + Send + 'static,
    T: for<'any> pyo3::conversion::IntoPyObject<'any> + Send + 'static,
{
    pyo3_async_runtimes::tokio::future_into_py(
        py,
        async move { fut.await.map_err(map_client_error) },
    )
}

/// Connect to etcd; resolves to a [`ProtoClient`].
#[gen_stub_pyfunction]
#[pyfunction]
fn par_connect<'py>(py: Python<'py>, endpoints: Vec<String>) -> PyResult<Bound<'py, PyAny>> {
    bridge(py, async move {
        let refs: Vec<&str> = endpoints.iter().map(String::as_str).collect();
        let client = etcd3_rpy_core::proto::connect(&refs).await?;
        Ok(ProtoClient { client })
    })
}

/// Store a key-value pair.
#[gen_stub_pyfunction]
#[pyfunction]
fn par_put<'py>(
    py: Python<'py>,
    client: &ProtoClient,
    key: Vec<u8>,
    value: Vec<u8>,
) -> PyResult<Bound<'py, PyAny>> {
    let mut client = client.client.clone();
    bridge(py, async move {
        etcd3_rpy_core::proto::put(&mut client, key, value)
            .await
            .map(|_| ())
    })
}

/// Read one key; resolves to `bytes | None`.
#[gen_stub_pyfunction]
#[pyfunction]
fn par_range<'py>(
    py: Python<'py>,
    client: &ProtoClient,
    key: Vec<u8>,
) -> PyResult<Bound<'py, PyAny>> {
    let mut client = client.client.clone();
    bridge(py, async move {
        etcd3_rpy_core::proto::range(&mut client, key).await
    })
}

/// Store `count` numbered keys under `prefix` in transactions of 128 puts.
#[gen_stub_pyfunction]
#[pyfunction]
fn proto_put_batch<'py>(
    py: Python<'py>,
    client: &ProtoClient,
    prefix: Vec<u8>,
    count: usize,
) -> PyResult<Bound<'py, PyAny>> {
    let mut client = client.client.clone();
    bridge(py, async move {
        etcd3_rpy_core::proto::put_batch(&mut client, prefix, count)
            .await
            .map(|_| ())
    })
}

/// Synthetic no-op: one bridge crossing, no work.
#[gen_stub_pyfunction]
#[pyfunction]
fn par_noop<'py>(py: Python<'py>, value: u64) -> PyResult<Bound<'py, PyAny>> {
    pyo3_async_runtimes::tokio::future_into_py(py, async move { Ok(value) })
}

/// Shared flag flipped when the awaited Rust future is dropped; lets the
/// cancellation checks observe the drop.
#[gen_stub_pyclass]
#[pyclass]
pub struct DropFlag {
    inner: Arc<AtomicBool>,
}

#[pymethods]
impl DropFlag {
    #[new]
    fn new() -> Self {
        Self {
            inner: Arc::new(AtomicBool::new(false)),
        }
    }

    /// True once the Rust future behind the awaited call was dropped.
    #[getter]
    fn dropped(&self) -> bool {
        self.inner.load(Ordering::SeqCst)
    }
}

/// Synthetic delay on the async runtime; flips `flag` when dropped.
#[gen_stub_pyfunction]
#[pyfunction]
fn par_slow<'py>(py: Python<'py>, delay_ms: u64, flag: &DropFlag) -> PyResult<Bound<'py, PyAny>> {
    let flag = flag.inner.clone();
    pyo3_async_runtimes::tokio::future_into_py(py, async move {
        struct SetOnDrop(Arc<AtomicBool>);
        impl Drop for SetOnDrop {
            fn drop(&mut self) {
                self.0.store(true, Ordering::SeqCst);
            }
        }
        let _guard = SetOnDrop(flag);
        tokio::time::sleep(Duration::from_millis(delay_ms)).await;
        Ok(())
    })
}

/// Synthetic panic inside the bridge task; the panic must surface as an
/// exception, never abort the process.
#[gen_stub_pyfunction]
#[pyfunction]
fn par_boom<'py>(py: Python<'py>) -> PyResult<Bound<'py, PyAny>> {
    pyo3_async_runtimes::tokio::future_into_py(py, async {
        panic!("prototype synthetic panic");
        #[allow(unreachable_code)]
        Ok(())
    })
}

/// Connect to etcd on the sync runtime; the GIL is released for the call.
#[gen_stub_pyfunction]
#[pyfunction]
fn sync_connect(py: Python<'_>, endpoints: Vec<String>) -> PyResult<ProtoClient> {
    let runtime = sync_runtime()?;
    let refs: Vec<&str> = endpoints.iter().map(String::as_str).collect();
    let client = py
        .detach(move || runtime.block_on(etcd3_rpy_core::proto::connect(&refs)))
        .map_err(map_client_error)?;
    Ok(ProtoClient { client })
}

/// Store a key-value pair on the sync runtime.
#[gen_stub_pyfunction]
#[pyfunction]
fn sync_put(py: Python<'_>, client: &ProtoClient, key: Vec<u8>, value: Vec<u8>) -> PyResult<()> {
    let runtime = sync_runtime()?;
    let mut client = client.client.clone();
    py.detach(move || runtime.block_on(etcd3_rpy_core::proto::put(&mut client, key, value)))
        .map(|_| ())
        .map_err(map_client_error)
}

/// Read one key on the sync runtime.
#[gen_stub_pyfunction]
#[pyfunction]
fn sync_range(py: Python<'_>, client: &ProtoClient, key: Vec<u8>) -> PyResult<Option<Vec<u8>>> {
    let runtime = sync_runtime()?;
    let mut client = client.client.clone();
    py.detach(move || runtime.block_on(etcd3_rpy_core::proto::range(&mut client, key)))
        .map_err(map_client_error)
}

/// Synthetic blocking delay on the sync runtime, for the GIL-release check.
#[gen_stub_pyfunction]
#[pyfunction]
fn sync_slow(py: Python<'_>, delay_ms: u64) -> PyResult<()> {
    // the timer future must be created on the runtime, not on the caller
    block_on_detached(py, async move {
        tokio::time::sleep(Duration::from_millis(delay_ms)).await;
    })
}

/// Register the module's functions and classes.
pub fn register(module: &Bound<'_, PyModule>) -> PyResult<()> {
    module.add_function(wrap_pyfunction!(par_connect, module)?)?;
    module.add_function(wrap_pyfunction!(par_put, module)?)?;
    module.add_function(wrap_pyfunction!(par_range, module)?)?;
    module.add_function(wrap_pyfunction!(proto_put_batch, module)?)?;
    module.add_function(wrap_pyfunction!(par_noop, module)?)?;
    module.add_function(wrap_pyfunction!(par_slow, module)?)?;
    module.add_function(wrap_pyfunction!(par_boom, module)?)?;
    module.add_function(wrap_pyfunction!(sync_connect, module)?)?;
    module.add_function(wrap_pyfunction!(sync_put, module)?)?;
    module.add_function(wrap_pyfunction!(sync_range, module)?)?;
    module.add_function(wrap_pyfunction!(sync_slow, module)?)?;
    module.add_class::<ProtoClient>()?;
    module.add_class::<DropFlag>()?;
    Ok(())
}
