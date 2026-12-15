//! PyO3 bindings for etcd3-rpy.
//!
//! This crate is a thin translator only: type conversions and the
//! Python/Rust bridge. All logic lives in `etcd3-rpy-core`.

#![deny(unsafe_code)]

use pyo3::prelude::*;
use pyo3_stub_gen::derive::gen_stub_pyfunction;

/// Return the library version.
#[gen_stub_pyfunction]
#[pyfunction]
fn version() -> &'static str {
    etcd3_rpy_core::VERSION
}

#[pymodule]
fn _native(m: &Bound<'_, PyModule>) -> PyResult<()> {
    m.add_function(wrap_pyfunction!(version, m)?)?;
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
