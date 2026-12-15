//! The mapping from core errors onto the Python exception classes of the
//! installed `etcd3_rpy.exceptions` module.
//!
//! The classes live in Python because the hierarchy needs multiple
//! inheritance (`EtcdInvalidArgument` is also a `ValueError`), docstrings
//! and typed attributes. The mapping itself is exhaustive on purpose: a new
//! core variant must not compile without a decision about its class.

use etcd3_rpy_core::error::Error as CoreError;
use pyo3::prelude::*;

/// One mapped error: the class name in `etcd3_rpy.exceptions`, the status
/// code name when the class is a status error, and the message.
pub(crate) struct Mapped {
    pub(crate) class: &'static str,
    pub(crate) code: Option<&'static str>,
    pub(crate) message: String,
}

/// The pure mapping decision, testable without an interpreter.
pub(crate) fn mapping(err: &CoreError) -> Mapped {
    match err {
        CoreError::InvalidArgument(message) => Mapped {
            class: "EtcdInvalidArgument",
            code: None,
            message: message.clone(),
        },
        CoreError::Unavailable(message) => Mapped {
            class: "EtcdUnavailable",
            code: None,
            message: message.clone(),
        },
        CoreError::AuthFailed { code, message } => Mapped {
            class: "EtcdAuthFailed",
            code: Some(code.name()),
            message: message.clone(),
        },
        CoreError::RequestRejected { code, message } => Mapped {
            class: "EtcdRequestError",
            code: Some(code.name()),
            message: message.clone(),
        },
        CoreError::ServerFailed { code, message } => Mapped {
            class: "EtcdServerError",
            code: Some(code.name()),
            message: message.clone(),
        },
        // One Python class for the library's own state; the message tells a
        // forked child, a closed client and an internal failure apart.
        CoreError::ForkedProcess => Mapped {
            class: "EtcdRuntimeError",
            code: None,
            message: err.to_string(),
        },
        CoreError::ClientClosed => Mapped {
            class: "EtcdRuntimeError",
            code: None,
            message: err.to_string(),
        },
        CoreError::Internal(message) => Mapped {
            class: "EtcdRuntimeError",
            code: None,
            message: format!("internal error: {message}"),
        },
    }
}

/// Build the Python exception for a core error by looking the class up in
/// the installed package.
pub(crate) fn map_error(py: Python<'_>, err: CoreError) -> PyErr {
    let mapped = mapping(&err);
    let module = match py.import("etcd3_rpy.exceptions") {
        Ok(module) => module,
        Err(import_error) => return import_error,
    };
    let class = match module.getattr(mapped.class) {
        Ok(class) => class,
        Err(attr_error) => return attr_error,
    };
    let built = match mapped.code {
        Some(code) => class.call1((code, mapped.message)),
        None => class.call1((mapped.message,)),
    };
    match built {
        Ok(instance) => PyErr::from_value(instance),
        Err(call_error) => call_error,
    }
}

/// Map a core error from a context that does not hold the GIL yet.
pub(crate) fn map_core_error(err: CoreError) -> PyErr {
    Python::attach(|py| map_error(py, err))
}

/// Raise `EtcdRuntimeError` with a plain message: the library's own state,
/// not a failure of etcd.
pub(crate) fn runtime_error(py: Python<'_>, message: String) -> PyErr {
    raise_simple(py, "EtcdRuntimeError", message)
}

/// Raise the bridge crate's panic exception with a message; the panic class
/// stays outside `EtcdError`: a panic is a library bug, not etcd work.
pub(crate) fn rust_panic(message: String) -> PyErr {
    pyo3_async_runtimes::err::RustPanic::new_err(format!("rust panic: {message}"))
}

fn raise_simple(py: Python<'_>, class: &'static str, message: String) -> PyErr {
    let module = match py.import("etcd3_rpy.exceptions") {
        Ok(module) => module,
        Err(import_error) => return import_error,
    };
    let class = match module.getattr(class) {
        Ok(class) => class,
        Err(attr_error) => return attr_error,
    };
    match class.call1((message,)) {
        Ok(instance) => PyErr::from_value(instance),
        Err(call_error) => call_error,
    }
}

#[cfg(test)]
mod tests {
    use super::mapping;
    use etcd3_rpy_core::error::{Code, Error as CoreError};

    #[test]
    fn every_core_variant_maps_to_its_class() {
        // (core error, Python class name, status code name)
        let table: [(CoreError, &str, Option<&str>); 8] = [
            (
                CoreError::InvalidArgument("bad".into()),
                "EtcdInvalidArgument",
                None,
            ),
            (
                CoreError::Unavailable("down".into()),
                "EtcdUnavailable",
                None,
            ),
            (
                CoreError::AuthFailed {
                    code: Code::Unauthenticated,
                    message: "no".into(),
                },
                "EtcdAuthFailed",
                Some("UNAUTHENTICATED"),
            ),
            (
                CoreError::RequestRejected {
                    code: Code::OutOfRange,
                    message: "no".into(),
                },
                "EtcdRequestError",
                Some("OUT_OF_RANGE"),
            ),
            (
                CoreError::ServerFailed {
                    code: Code::Internal,
                    message: "no".into(),
                },
                "EtcdServerError",
                Some("INTERNAL"),
            ),
            (CoreError::ForkedProcess, "EtcdRuntimeError", None),
            (CoreError::ClientClosed, "EtcdRuntimeError", None),
            (CoreError::Internal("boom".into()), "EtcdRuntimeError", None),
        ];
        for (err, class, code) in table {
            let mapped = mapping(&err);
            assert_eq!(mapped.class, class, "case {class}");
            assert_eq!(mapped.code, code, "case {class}");
            assert!(!mapped.message.is_empty(), "case {class}");
        }
    }
}
