//! The two runtimes of the library and the seam that starts them.
//!
//! The async runtime is the one owned by the bridge crate: `configure()`
//! collects the settings before the first operation, and the first async
//! entry point starts the runtime through
//! [`ensure_runtime_ready`]. The sync runtime is a separate lazy runtime
//! for the blocking facade; it has no knobs on purpose, because every
//! caller's thread parks a blocking-pool thread during `block_on` and a
//! cap would limit concurrent sync callers.
//!
//! A runtime belongs to the process that created it: every holder remembers
//! its PID and refuses to work in a forked child.

use std::panic::{AssertUnwindSafe, catch_unwind};
use std::sync::Mutex;
use std::sync::OnceLock;
use std::sync::atomic::{AtomicBool, Ordering};

use etcd3_rpy_core::error::Error as CoreError;
use etcd3_rpy_core::process::ProcessGuard;
use pyo3::exceptions::PyRuntimeError;
use pyo3::prelude::*;
use pyo3_stub_gen::derive::gen_stub_pyfunction;
use tokio::runtime::Runtime;

use crate::exceptions;

/// The async-runtime settings `configure()` collects before the first
/// operation.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
struct Config {
    worker_threads: Option<usize>,
    max_blocking_threads: Option<usize>,
}

/// The ceiling of the delivery pool. Every completed call delivers its
/// result from the runtime's blocking pool while holding the GIL, so a busy
/// asyncio loop parks one pool thread per in-flight call; the default tokio
/// ceiling of 512 let the prototype's benches grow to hundreds of threads.
/// With the lower ceiling extra deliveries queue until the GIL frees, which
/// it does regularly.
const DEFAULT_MAX_BLOCKING_THREADS: usize = 64;

struct AsyncHolder {
    config: Mutex<Config>,
    started: AtomicBool,
    guard: ProcessGuard,
}

static ASYNC_HOLDER: OnceLock<AsyncHolder> = OnceLock::new();

fn async_holder() -> &'static AsyncHolder {
    ASYNC_HOLDER.get_or_init(|| AsyncHolder {
        config: Mutex::new(Config::default()),
        started: AtomicBool::new(false),
        guard: ProcessGuard::new(),
    })
}

/// The sync runtime of the blocking facade, created on first use.
static SYNC_RUNTIME: OnceLock<Result<Runtime, String>> = OnceLock::new();
static SYNC_PID: OnceLock<u32> = OnceLock::new();

/// Make the async runtime exist, configured with the collected settings.
///
/// The crate cannot report whether its runtime already exists, and a
/// builder stored after the build is ignored; that is why the started flag
/// is ours, and why the runtime is built right here instead of at the
/// crate's first use: it narrows the window in which another module of the
/// process could build the runtime before us.
pub(crate) fn ensure_runtime_ready() -> PyResult<()> {
    let holder = async_holder();
    holder.guard.check().map_err(exceptions::map_core_error)?;
    // The first starter wins; a concurrent loser either saw the flag set or
    // swapped it with the same settings snapshot, and the crate itself
    // guarantees a single build.
    if holder.started.swap(true, Ordering::SeqCst) {
        return Ok(());
    }
    let snapshot = *holder.config.lock().unwrap();
    let mut builder = tokio::runtime::Builder::new_multi_thread();
    builder.enable_all().thread_name("etcd3-rpy-async");
    if let Some(workers) = snapshot.worker_threads {
        builder.worker_threads(workers);
    }
    builder.max_blocking_threads(
        snapshot
            .max_blocking_threads
            .unwrap_or(DEFAULT_MAX_BLOCKING_THREADS),
    );
    // Store the builder, then build at once: a builder stored after the
    // crate's runtime exists would be silently ignored.
    pyo3_async_runtimes::tokio::init(builder);
    let built = catch_unwind(AssertUnwindSafe(|| {
        pyo3_async_runtimes::tokio::get_runtime();
    }));
    match built {
        Ok(()) => Ok(()),
        Err(payload) => {
            let reason = panic_message(payload.as_ref());
            Python::attach(|py| {
                Err(exceptions::runtime_error(
                    py,
                    format!("failed to build the async runtime: {reason}"),
                ))
            })
        }
    }
}

/// Configure the async runtime before the first operation.
///
/// Repeated calls merge into the collected settings: only the arguments
/// given are replaced. After the first async operation the runtime already
/// exists and the settings cannot apply, so the call fails with an
/// [`exceptions::runtime_error`] - the same contract
/// `torch.set_num_interop_threads` has. Only synchronous operations do not
/// count: the sync runtime is not configurable.
#[gen_stub_pyfunction]
#[pyfunction(signature = (worker_threads=None, max_blocking_threads=None))]
pub(crate) fn configure<'py>(
    py: Python<'py>,
    #[gen_stub(override_type(
        type_repr = "typing.Optional[builtins.int]",
        imports = ("typing"),
    ))]
    worker_threads: Option<&Bound<'py, PyAny>>,
    #[gen_stub(override_type(
        type_repr = "typing.Optional[builtins.int]",
        imports = ("typing"),
    ))]
    max_blocking_threads: Option<&Bound<'py, PyAny>>,
) -> PyResult<()> {
    let worker_threads = int_or_invalid(py, worker_threads, "worker_threads")?;
    let max_blocking_threads = int_or_invalid(py, max_blocking_threads, "max_blocking_threads")?;
    let worker_threads =
        validated(worker_threads, "worker_threads").map_err(exceptions::map_core_error)?;
    let max_blocking_threads = validated(max_blocking_threads, "max_blocking_threads")
        .map_err(exceptions::map_core_error)?;
    let holder = async_holder();
    holder.guard.check().map_err(exceptions::map_core_error)?;
    if holder.started.load(Ordering::SeqCst) {
        return Err(exceptions::runtime_error(
            py,
            "configure() must be called before the first async operation; \
             the async runtime has already started"
                .to_string(),
        ));
    }
    let mut config = holder.config.lock().unwrap();
    if let Some(value) = worker_threads {
        config.worker_threads = Some(value);
    }
    if let Some(value) = max_blocking_threads {
        config.max_blocking_threads = Some(value);
    }
    Ok(())
}

/// Extract an integer argument, rejecting non-integers as invalid
/// arguments: the settings contract is about values, not types.
fn int_or_invalid<'py>(
    py: Python<'py>,
    value: Option<&Bound<'py, PyAny>>,
    name: &str,
) -> PyResult<Option<isize>> {
    match value {
        None => Ok(None),
        Some(any) => any.extract::<isize>().map(Some).map_err(|_| {
            exceptions::map_error(
                py,
                CoreError::InvalidArgument(format!("{name} must be an integer")),
            )
        }),
    }
}

/// Zero, negative and otherwise unusable numbers are invalid arguments;
/// valid ones pass through. Validation happens before any setting changes.
fn validated(value: Option<isize>, name: &str) -> Result<Option<usize>, CoreError> {
    match value {
        None => Ok(None),
        Some(count) if count <= 0 => Err(CoreError::InvalidArgument(format!(
            "{name} must be a positive integer"
        ))),
        Some(count) => Ok(Some(count.max(0) as usize)),
    }
}

/// The sync runtime, remembering the process it was built in.
fn sync_runtime() -> PyResult<&'static Runtime> {
    // A runtime created in the parent is dead in the child; a runtime not
    // created yet initializes fresh, so a child that only ever works
    // synchronously is unaffected by the fork.
    if let Some(pid) = SYNC_PID.get()
        && *pid != std::process::id()
    {
        return Err(exceptions::map_core_error(CoreError::ForkedProcess));
    }
    match SYNC_RUNTIME.get_or_init(|| {
        SYNC_PID.set(std::process::id()).ok();
        tokio::runtime::Builder::new_multi_thread()
            .enable_all()
            .thread_name("etcd3-rpy-sync")
            .build()
            .map_err(|err| format!("failed to build the sync runtime: {err}"))
    }) {
        Ok(runtime) => Ok(runtime),
        Err(message) => Err(PyRuntimeError::new_err(message.clone())),
    }
}

/// Run a core future to completion on the sync runtime with the GIL
/// released for the whole call. A panic inside is caught and surfaces as
/// the panic exception, never as an abort.
///
/// Only ever call this from Python threads: `block_on` inside the async
/// runtime's context would panic, and the sync facade has no task that
/// could do that.
pub(crate) fn block_on_detached<T, F>(py: Python<'_>, fut: F) -> PyResult<T>
where
    F: std::future::Future<Output = Result<T, CoreError>> + Send + 'static,
    T: Send + 'static,
{
    let runtime = sync_runtime()?;
    let outcome = py.detach(move || catch_unwind(AssertUnwindSafe(move || runtime.block_on(fut))));
    match outcome {
        Ok(Ok(value)) => Ok(value),
        Ok(Err(err)) => Err(exceptions::map_error(py, err)),
        Err(payload) => Err(exceptions::rust_panic(panic_message(payload.as_ref()))),
    }
}

/// The message of a panic payload, for both common payload types.
pub(crate) fn panic_message(payload: &(dyn std::any::Any + Send)) -> String {
    if let Some(text) = payload.downcast_ref::<&str>() {
        (*text).to_string()
    } else if let Some(text) = payload.downcast_ref::<String>() {
        text.clone()
    } else {
        "panic of an unknown payload type".to_string()
    }
}

#[cfg(test)]
mod tests {
    use super::{Config, panic_message, validated};
    use etcd3_rpy_core::error::Error as CoreError;

    #[test]
    fn validated_rejects_non_positive_numbers() {
        for value in [0, -1, -100] {
            let err = validated(Some(value), "worker_threads").unwrap_err();
            assert!(
                matches!(err, CoreError::InvalidArgument(_)),
                "value {value} must be rejected"
            );
        }
        assert_eq!(validated(None, "worker_threads").unwrap(), None);
        assert_eq!(validated(Some(4), "worker_threads").unwrap(), Some(4));
    }

    #[test]
    fn config_default_has_no_overrides() {
        let config = Config::default();
        assert_eq!(config.worker_threads, None);
        assert_eq!(config.max_blocking_threads, None);
    }

    #[test]
    fn panic_message_reads_str_and_string_payloads() {
        assert_eq!(panic_message(&"text panic"), "text panic");
        assert_eq!(panic_message(&(String::from("owned panic"))), "owned panic");
        assert_eq!(panic_message(&(7u32)), "panic of an unknown payload type");
    }
}
