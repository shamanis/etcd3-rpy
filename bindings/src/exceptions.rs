//! The mapping from core errors onto the Python exception classes of the
//! installed `etcd3_rpy.exceptions` module.
//!
//! The classes live in Python because the hierarchy needs multiple
//! inheritance (`EtcdInvalidArgument` is also a `ValueError`), docstrings
//! and typed attributes. The mapping itself is exhaustive on purpose: a new
//! core variant must not compile without a decision about its class.

use etcd3_rpy_core::error::Error as CoreError;
use pyo3::exceptions::PyRuntimeError;
use pyo3::prelude::*;

/// One mapped error: the class name in `etcd3_rpy.exceptions`, the status
/// code name when the class is a status error, the revision attribute when
/// the class is a watch outcome, and the message.
pub(crate) struct Mapped {
    pub(crate) class: &'static str,
    pub(crate) code: Option<&'static str>,
    pub(crate) revision: Option<i64>,
    pub(crate) message: String,
}

/// The pure mapping decision, testable without an interpreter.
pub(crate) fn mapping(err: &CoreError) -> Mapped {
    match err {
        CoreError::InvalidArgument(message) => Mapped {
            class: "EtcdInvalidArgument",
            code: None,
            revision: None,
            message: message.clone(),
        },
        CoreError::Unavailable(message) => Mapped {
            class: "EtcdUnavailable",
            code: None,
            revision: None,
            message: message.clone(),
        },
        CoreError::AuthFailed { code, message } => Mapped {
            class: "EtcdAuthFailed",
            code: Some(code.name()),
            revision: None,
            message: message.clone(),
        },
        CoreError::RequestRejected { code, message } => Mapped {
            class: "EtcdRequestError",
            code: Some(code.name()),
            revision: None,
            message: message.clone(),
        },
        // A gone lease: always the NOT_FOUND code on the Python side —
        // `EtcdLeaseExpired` is a subclass of `EtcdRequestError`.
        CoreError::LeaseExpired { message } => Mapped {
            class: "EtcdLeaseExpired",
            code: Some("NOT_FOUND"),
            revision: None,
            message: message.clone(),
        },
        CoreError::ServerFailed { code, message } => Mapped {
            class: "EtcdServerError",
            code: Some(code.name()),
            revision: None,
            message: message.clone(),
        },
        // One Python class for the library's own state; the message tells a
        // forked child, a closed client and an internal failure apart.
        CoreError::ForkedProcess => Mapped {
            class: "EtcdRuntimeError",
            code: None,
            revision: None,
            message: err.to_string(),
        },
        CoreError::ClientClosed => Mapped {
            class: "EtcdRuntimeError",
            code: None,
            revision: None,
            message: err.to_string(),
        },
        CoreError::Internal(message) => Mapped {
            class: "EtcdRuntimeError",
            code: None,
            revision: None,
            message: format!("internal error: {message}"),
        },
        // The watch outcomes carry their data as typed attributes: the
        // revision to resume from, the compaction floor, the reason text.
        CoreError::WatchInterrupted {
            resume_revision,
            message,
        } => Mapped {
            class: "EtcdWatchInterrupted",
            code: None,
            revision: Some(*resume_revision),
            message: message.clone(),
        },
        CoreError::WatchCompacted {
            compact_revision,
            reason,
        } => Mapped {
            class: "EtcdCompacted",
            code: None,
            revision: Some(*compact_revision),
            message: reason.clone(),
        },
        CoreError::WatchCancelled { reason } => Mapped {
            class: "EtcdWatchCancelled",
            code: None,
            revision: None,
            message: reason.clone(),
        },
    }
}

/// Build the Python exception for a core error by looking the class up in
/// the installed package.
pub(crate) fn map_error(py: Python<'_>, err: CoreError) -> PyErr {
    let mapped = mapping(&err);
    // The data calls of a client without an identity read "etcdserver:
    // user name is empty"; the maintenance calls — defragmentation,
    // snapshot, hash — read "auth: user name is empty" (3.5.36). Both say
    // nothing about the fix: point at both paths of `connect` without
    // touching the etcd text (issue etcd3-py#41 made this error look like
    // broken auth).
    let needs_hint = mapped.class == "EtcdAuthFailed"
        && (mapped.message == "etcdserver: user name is empty"
            || mapped.message == "auth: user name is empty");
    let module = match py.import("etcd3_rpy.exceptions") {
        Ok(module) => module,
        Err(import_error) => return import_error,
    };
    let class = match module.getattr(mapped.class) {
        Ok(class) => class,
        Err(attr_error) => return attr_error,
    };
    let built = match (mapped.code, mapped.revision) {
        (Some(code), None) => class.call1((code, mapped.message)),
        (None, Some(revision)) => class.call1((revision, mapped.message)),
        (None, None) => class.call1((mapped.message,)),
        (Some(_), Some(_)) => {
            // No class takes both a status code and a revision today; the
            // mapping table keeps them apart.
            return PyRuntimeError::new_err(format!(
                "internal error: the exception class {} cannot take both a status code \
                 and a revision",
                mapped.class
            ));
        }
    };
    match built {
        Ok(instance) => {
            if needs_hint {
                let _ = instance.call_method1(
                    "add_note",
                    (
                        "etcd requires authentication: pass `user` and `password` to `connect`, \
                         or connect with a client certificate whose CN names an etcd user",
                    ),
                );
            }
            PyErr::from_value(instance)
        }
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
    fn the_user_name_is_empty_refusal_carries_the_connect_hint() {
        // The hint is decided from the mapping alone, before any exception
        // is built; only this one message earns it.
        let earns = |err: CoreError| {
            let mapped = mapping(&err);
            mapped.class == "EtcdAuthFailed" && mapped.message == "etcdserver: user name is empty"
        };
        assert!(earns(CoreError::AuthFailed {
            code: Code::InvalidArgument,
            message: "etcdserver: user name is empty".into(),
        }));
        assert!(!earns(CoreError::AuthFailed {
            code: Code::InvalidArgument,
            message: "etcdserver: user name is empty ".into(),
        }));
        assert!(!earns(CoreError::AuthFailed {
            code: Code::PermissionDenied,
            message: "etcdserver: permission denied".into(),
        }));
        assert!(!earns(CoreError::RequestRejected {
            code: Code::InvalidArgument,
            message: "etcdserver: user name is empty".into(),
        }));
    }

    #[test]
    fn every_core_variant_maps_to_its_class() {
        // (core error, Python class name, status code name, revision)
        let table: [(CoreError, &str, Option<&str>, Option<i64>); 12] = [
            (
                CoreError::InvalidArgument("bad".into()),
                "EtcdInvalidArgument",
                None,
                None,
            ),
            (
                CoreError::Unavailable("down".into()),
                "EtcdUnavailable",
                None,
                None,
            ),
            (
                CoreError::AuthFailed {
                    code: Code::Unauthenticated,
                    message: "no".into(),
                },
                "EtcdAuthFailed",
                Some("UNAUTHENTICATED"),
                None,
            ),
            (
                CoreError::RequestRejected {
                    code: Code::OutOfRange,
                    message: "no".into(),
                },
                "EtcdRequestError",
                Some("OUT_OF_RANGE"),
                None,
            ),
            (
                CoreError::LeaseExpired {
                    message: "lease not found".into(),
                },
                "EtcdLeaseExpired",
                Some("NOT_FOUND"),
                None,
            ),
            (
                CoreError::ServerFailed {
                    code: Code::Internal,
                    message: "no".into(),
                },
                "EtcdServerError",
                Some("INTERNAL"),
                None,
            ),
            (CoreError::ForkedProcess, "EtcdRuntimeError", None, None),
            (CoreError::ClientClosed, "EtcdRuntimeError", None, None),
            (
                CoreError::Internal("boom".into()),
                "EtcdRuntimeError",
                None,
                None,
            ),
            (
                CoreError::WatchInterrupted {
                    resume_revision: 41,
                    message: "gone".into(),
                },
                "EtcdWatchInterrupted",
                None,
                Some(41),
            ),
            (
                CoreError::WatchCompacted {
                    compact_revision: 30,
                    reason: "compacted".into(),
                },
                "EtcdCompacted",
                None,
                Some(30),
            ),
            (
                CoreError::WatchCancelled {
                    reason: "cancelled".into(),
                },
                "EtcdWatchCancelled",
                None,
                None,
            ),
        ];
        for (err, class, code, revision) in table {
            let mapped = mapping(&err);
            assert_eq!(mapped.class, class, "case {class}");
            assert_eq!(mapped.code, code, "case {class}");
            assert_eq!(mapped.revision, revision, "case {class}");
            assert!(!mapped.message.is_empty(), "case {class}");
        }
    }
}
