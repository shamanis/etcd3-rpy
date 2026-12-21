//! PyO3 bindings for etcd3-rpy.
//!
//! This crate is a thin translator only: type conversions and the
//! Python/Rust bridge. All logic lives in `etcd3-rpy-core`.

#![deny(unsafe_code)]

mod auth;
mod bridge;
mod client;
mod cluster;
mod convert;
mod exceptions;
mod kv;
mod lease;
mod maintenance;
mod runtime;
#[cfg(debug_assertions)]
mod test_hooks;
mod txn;
mod watch;

use pyo3::prelude::*;
use pyo3_stub_gen::derive::gen_stub_pyfunction;

/// Return the library version.
#[gen_stub_pyfunction]
#[pyfunction]
fn version() -> &'static str {
    etcd3_rpy_core::VERSION
}

#[pymodule]
fn _native(py: Python<'_>, m: &Bound<'_, PyModule>) -> PyResult<()> {
    m.add_function(wrap_pyfunction!(version, m)?)?;
    m.add_function(wrap_pyfunction!(runtime::configure, m)?)?;
    // Make the bridge crate's panic exception catchable from Python; it is
    // re-exported by the package so users can catch it without importing
    // the bridge crate's module.
    m.add(
        "RustPanic",
        py.get_type::<pyo3_async_runtimes::err::RustPanic>(),
    )?;
    auth::register(m)?;
    client::register(m)?;
    cluster::register(m)?;
    kv::register(m)?;
    lease::register(m)?;
    maintenance::register(m)?;
    txn::register(m)?;
    watch::register(m)?;
    #[cfg(debug_assertions)]
    test_hooks::register(py, m)?;
    Ok(())
}

/// Gathers stub information from the workspace-root `pyproject.toml`
/// (the generated `define_stub_info_gatherer!` default looks next to this
/// crate's manifest, ours lives one level up).
pub fn stub_info() -> pyo3_stub_gen::Result<pyo3_stub_gen::StubInfo> {
    pyo3_stub_gen::StubInfo::from_pyproject_toml(concat!(
        env!("CARGO_MANIFEST_DIR"),
        "/../pyproject.toml"
    ))
}
