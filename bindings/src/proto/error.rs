//! Prototype exception classes and the mapping from `etcd-client` errors.

use etcd3_rpy_core::proto::etcd_client;
use pyo3::create_exception;
use pyo3::exceptions::PyException;
use pyo3::prelude::*;

create_exception!(etcd3_rpy._native, ProtoError, PyException);
create_exception!(etcd3_rpy._native, ProtoUnavailable, ProtoError);
create_exception!(etcd3_rpy._native, ProtoGrpc, ProtoError);

/// Map an `etcd-client` error onto the prototype exception classes.
pub fn map_client_error(err: etcd_client::Error) -> PyErr {
    if etcd3_rpy_core::proto::is_unavailable(&err) {
        return ProtoUnavailable::new_err(err.to_string());
    }
    match &err {
        etcd_client::Error::GRpcStatus(_) => ProtoGrpc::new_err(err.to_string()),
        _ => ProtoError::new_err(err.to_string()),
    }
}
