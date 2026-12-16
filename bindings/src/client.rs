//! The two clients: async-first and its sync twin with the same methods.
//!
//! Each client opens its own connection on its own runtime: the async one
//! through the bridge, the sync one with `block_on` on the sync runtime.
//! Leaving the context manager closes the client.

use std::sync::Arc;

use etcd3_rpy_core::client::Client as CoreClient;
use pyo3::prelude::*;
use pyo3::types::PyType;
use pyo3_stub_gen::derive::{gen_stub_pyclass, gen_stub_pymethods};

use crate::bridge::future_into_py;
use crate::kv::{AsyncKv, Kv};
use crate::lease::{AsyncLease, Lease};
use crate::runtime::block_on_detached;
use crate::watch::{AsyncWatch, Watch};

/// The async client.
#[gen_stub_pyclass]
#[pyclass]
#[derive(Clone)]
pub(crate) struct AsyncClient {
    core: Arc<CoreClient>,
}

#[gen_stub_pymethods]
#[pymethods]
impl AsyncClient {
    /// Open a connection to one or more etcd endpoints.
    ///
    /// The connection is lazy: `connect` validates the addresses, and the
    /// first operation talks to etcd. When etcd is unreachable at that
    /// moment the operation fails; the same client keeps working once etcd
    /// is back.
    #[classmethod]
    #[gen_stub(override_return_type(
        type_repr = "typing.Awaitable[AsyncClient]",
        imports = ("typing"),
    ))]
    fn connect<'py>(
        _cls: &Bound<'py, PyType>,
        py: Python<'py>,
        endpoints: Vec<String>,
    ) -> PyResult<Bound<'py, PyAny>> {
        future_into_py(py, async move {
            let refs: Vec<&str> = endpoints.iter().map(String::as_str).collect();
            let client = CoreClient::connect(&refs).await?;
            Ok(AsyncClient {
                core: Arc::new(client),
            })
        })
    }

    /// Close the client. Later operations fail; calls already in flight
    /// finish on their own clones of the connection.
    #[gen_stub(override_return_type(
        type_repr = "typing.Awaitable[None]",
        imports = ("typing"),
    ))]
    fn close<'py>(&self, py: Python<'py>) -> PyResult<Bound<'py, PyAny>> {
        let client = self.core.clone();
        future_into_py(py, async move {
            client.close();
            Ok(())
        })
    }

    /// Key-value operations.
    #[getter]
    fn kv(&self) -> AsyncKv {
        AsyncKv::new(self.core.clone())
    }

    /// Watch operations.
    #[getter]
    fn watch(&self) -> AsyncWatch {
        AsyncWatch::new(self.core.clone())
    }

    /// Lease operations.
    #[getter]
    fn lease(&self) -> AsyncLease {
        AsyncLease::new(self.core.clone())
    }

    fn __aiter__(&self) -> Self {
        self.clone()
    }

    #[gen_stub(override_return_type(
        type_repr = "typing.Awaitable[AsyncClient]",
        imports = ("typing"),
    ))]
    fn __aenter__<'py>(&self, py: Python<'py>) -> PyResult<Bound<'py, PyAny>> {
        let client = self.clone();
        future_into_py(py, async move { Ok(client) })
    }

    /// Leaving the context closes the client.
    #[gen_stub(override_return_type(
        type_repr = "typing.Awaitable[None]",
        imports = ("typing"),
    ))]
    fn __aexit__<'py>(
        &self,
        py: Python<'py>,
        _exc_type: &Bound<'py, PyAny>,
        _exc_value: &Bound<'py, PyAny>,
        _traceback: &Bound<'py, PyAny>,
    ) -> PyResult<Bound<'py, PyAny>> {
        let client = self.core.clone();
        future_into_py(py, async move {
            client.close();
            Ok(())
        })
    }

    fn __repr__(&self) -> &'static str {
        "AsyncClient(<etcd>)"
    }
}

/// The synchronous client: the same methods as [`AsyncClient`], without
/// `await`. It opens its own connection on the dedicated sync runtime.
#[gen_stub_pyclass]
#[pyclass]
#[derive(Clone)]
pub(crate) struct Client {
    core: Arc<CoreClient>,
}

#[gen_stub_pymethods]
#[pymethods]
impl Client {
    /// Open a connection to one or more etcd endpoints.
    ///
    /// The connection is lazy: `connect` validates the addresses, and the
    /// first operation talks to etcd. When etcd is unreachable at that
    /// moment the operation fails; the same client keeps working once etcd
    /// is back.
    #[classmethod]
    fn connect(
        _cls: &Bound<'_, PyType>,
        py: Python<'_>,
        endpoints: Vec<String>,
    ) -> PyResult<Client> {
        block_on_detached(py, async move {
            let refs: Vec<&str> = endpoints.iter().map(String::as_str).collect();
            let client = CoreClient::connect(&refs).await?;
            Ok(Client {
                core: Arc::new(client),
            })
        })
    }

    /// Close the client. Later operations fail; calls already in flight
    /// finish on their own clones of the connection.
    fn close(&self) {
        self.core.close();
    }

    /// Key-value operations.
    #[getter]
    fn kv(&self) -> Kv {
        Kv::new(self.core.clone())
    }

    /// Watch operations.
    #[getter]
    fn watch(&self) -> Watch {
        Watch::new(self.core.clone())
    }

    /// Lease operations.
    #[getter]
    fn lease(&self) -> Lease {
        Lease::new(self.core.clone())
    }

    fn __enter__(&self) -> Self {
        self.clone()
    }

    /// Leaving the context closes the client.
    fn __exit__(
        &self,
        _exc_type: &Bound<'_, PyAny>,
        _exc_value: &Bound<'_, PyAny>,
        _traceback: &Bound<'_, PyAny>,
    ) {
        self.core.close();
    }

    fn __repr__(&self) -> &'static str {
        "Client(<etcd>)"
    }
}

/// Register the module's classes.
pub(crate) fn register(module: &Bound<'_, PyModule>) -> PyResult<()> {
    module.add_class::<AsyncClient>()?;
    module.add_class::<Client>()?;
    Ok(())
}
