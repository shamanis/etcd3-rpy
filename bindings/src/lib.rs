//! PyO3 bindings for etcd3-rpy.
//!
//! This crate is a thin translator only: type conversions and the
//! Python/Rust bridge. All logic lives in `etcd3-rpy-core`.

#![deny(unsafe_code)]

use pyo3::prelude::*;

/// Return the library version.
#[pyfunction]
fn version() -> &'static str {
    etcd3_rpy_core::VERSION
}

#[pymodule]
fn _native(m: &Bound<'_, PyModule>) -> PyResult<()> {
    m.add_function(wrap_pyfunction!(version, m)?)?;
    Ok(())
}
