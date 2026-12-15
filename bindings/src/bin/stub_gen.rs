//! Generate the committed type stub for `etcd3_rpy._native`.

use pyo3_stub_gen::Result;

fn main() -> Result<()> {
    etcd3_rpy_bindings::stub_info()?.generate()?;
    Ok(())
}
