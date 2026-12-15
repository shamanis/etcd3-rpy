//! Debug-only operations for the lifecycle tests: cancellation flags,
//! delays and panics on both runtimes. Compiled only into debug builds, so
//! a release wheel cannot contain them; the tests that need these hooks
//! skip with an explicit reason when they are absent.

use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::Duration;

use etcd3_rpy_core::error::Error as CoreError;
use pyo3::prelude::*;

use crate::bridge;
use crate::runtime::block_on_detached;

/// Shared flag flipped when the awaited Rust future is dropped; lets the
/// cancellation checks observe the drop.
#[pyclass]
pub(crate) struct DropFlag {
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

/// Synthetic no-op: one bridge crossing, no work.
#[pyfunction]
fn noop<'py>(py: Python<'py>, value: u64) -> PyResult<Bound<'py, PyAny>> {
    bridge::future_into_py(py, async move { Ok(value) })
}

/// Synthetic delay on the async runtime; flips `flag` when the future is
/// dropped.
#[pyfunction]
fn slow<'py>(py: Python<'py>, delay_ms: u64, flag: &DropFlag) -> PyResult<Bound<'py, PyAny>> {
    let flag = flag.inner.clone();
    bridge::future_into_py(py, async move {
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

/// Synthetic blocking delay on the sync runtime, for the GIL-release check.
#[pyfunction]
fn slow_sync(py: Python<'_>, delay_ms: u64) -> PyResult<()> {
    // The timer future must be created on the runtime, not on the caller.
    block_on_detached(py, async move {
        tokio::time::sleep(Duration::from_millis(delay_ms)).await;
        Ok(())
    })
}

/// Synthetic panic inside a bridge task; must surface as an exception, not
/// abort the process.
#[pyfunction]
fn panic<'py>(py: Python<'py>) -> PyResult<Bound<'py, PyAny>> {
    bridge::future_into_py(py, async {
        panic!("debug hook: rust panic");
        #[allow(unreachable_code)]
        Ok(())
    })
}

/// Synthetic panic inside a sync call; same contract on the sync path.
#[pyfunction]
fn panic_sync(py: Python<'_>) -> PyResult<()> {
    block_on_detached(py, async {
        panic!("debug hook: rust panic in sync");
        #[allow(unreachable_code)]
        Ok::<(), CoreError>(())
    })
}

/// Register the debug-only submodule.
pub(crate) fn register(py: Python<'_>, parent: &Bound<'_, PyModule>) -> PyResult<()> {
    let hooks = PyModule::new(py, "_test_hooks")?;
    hooks.add_function(wrap_pyfunction!(noop, &hooks)?)?;
    hooks.add_function(wrap_pyfunction!(slow, &hooks)?)?;
    hooks.add_function(wrap_pyfunction!(slow_sync, &hooks)?)?;
    hooks.add_function(wrap_pyfunction!(panic, &hooks)?)?;
    hooks.add_function(wrap_pyfunction!(panic_sync, &hooks)?)?;
    hooks.add_class::<DropFlag>()?;
    parent.add_submodule(&hooks)?;
    Ok(())
}
