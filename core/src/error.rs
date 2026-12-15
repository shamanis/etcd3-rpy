//! The error hierarchy of the core.
//!
//! Every failure becomes one of a small set of variants that answer the
//! caller's real questions: is etcd reachable, did it accept me, was the
//! request refused, did etcd fail on its side, or is this the library's own
//! state. The mapping from [`etcd_client::Error`] and [`tonic::Code`] is
//! exhaustive on purpose: a new variant or code must not compile without a
//! decision about the class a user will see.

use std::fmt;

use etcd_client;

/// A gRPC status code, as etcd and the transport report it.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Code {
    Ok,
    Cancelled,
    Unknown,
    InvalidArgument,
    DeadlineExceeded,
    NotFound,
    AlreadyExists,
    PermissionDenied,
    ResourceExhausted,
    FailedPrecondition,
    Aborted,
    OutOfRange,
    Unimplemented,
    Internal,
    Unavailable,
    DataLoss,
    Unauthenticated,
}

impl Code {
    /// The gRPC code name as it appears on the wire, for example
    /// `"INVALID_ARGUMENT"`; the Python layer exposes it as a string users
    /// can compare against the documented code names.
    pub const fn name(self) -> &'static str {
        match self {
            Code::Ok => "OK",
            Code::Cancelled => "CANCELLED",
            Code::Unknown => "UNKNOWN",
            Code::InvalidArgument => "INVALID_ARGUMENT",
            Code::DeadlineExceeded => "DEADLINE_EXCEEDED",
            Code::NotFound => "NOT_FOUND",
            Code::AlreadyExists => "ALREADY_EXISTS",
            Code::PermissionDenied => "PERMISSION_DENIED",
            Code::ResourceExhausted => "RESOURCE_EXHAUSTED",
            Code::FailedPrecondition => "FAILED_PRECONDITION",
            Code::Aborted => "ABORTED",
            Code::OutOfRange => "OUT_OF_RANGE",
            Code::Unimplemented => "UNIMPLEMENTED",
            Code::Internal => "INTERNAL",
            Code::Unavailable => "UNAVAILABLE",
            Code::DataLoss => "DATA_LOSS",
            Code::Unauthenticated => "UNAUTHENTICATED",
        }
    }
}

impl fmt::Display for Code {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(self.name())
    }
}

/// No catch-all arm: a new tonic code must not compile without a decision.
impl From<tonic::Code> for Code {
    fn from(code: tonic::Code) -> Self {
        match code {
            tonic::Code::Ok => Code::Ok,
            tonic::Code::Cancelled => Code::Cancelled,
            tonic::Code::Unknown => Code::Unknown,
            tonic::Code::InvalidArgument => Code::InvalidArgument,
            tonic::Code::DeadlineExceeded => Code::DeadlineExceeded,
            tonic::Code::NotFound => Code::NotFound,
            tonic::Code::AlreadyExists => Code::AlreadyExists,
            tonic::Code::PermissionDenied => Code::PermissionDenied,
            tonic::Code::ResourceExhausted => Code::ResourceExhausted,
            tonic::Code::FailedPrecondition => Code::FailedPrecondition,
            tonic::Code::Aborted => Code::Aborted,
            tonic::Code::OutOfRange => Code::OutOfRange,
            tonic::Code::Unimplemented => Code::Unimplemented,
            tonic::Code::Internal => Code::Internal,
            tonic::Code::Unavailable => Code::Unavailable,
            tonic::Code::DataLoss => Code::DataLoss,
            tonic::Code::Unauthenticated => Code::Unauthenticated,
        }
    }
}

/// The error type of the core.
#[derive(Debug, thiserror::Error)]
pub enum Error {
    /// A bad argument was passed to the library: fix the call, do not retry.
    #[error("invalid argument: {0}")]
    InvalidArgument(String),

    /// etcd is not reachable: a transport failure, a refused connection, or
    /// a gRPC `UNAVAILABLE` status. Tonic reports a refused TCP connection
    /// as that status, so both shapes must land in the same class.
    #[error("etcd is unavailable: {0}")]
    Unavailable(String),

    /// etcd rejected the credentials or the caller lacks permission.
    #[error("authentication failed: [{code}] {message}")]
    AuthFailed { code: Code, message: String },

    /// etcd refused the request itself; change the request, do not wait.
    #[error("request rejected: [{code}] {message}")]
    RequestRejected { code: Code, message: String },

    /// etcd failed on its own side while handling the request.
    #[error("etcd server error: [{code}] {message}")]
    ServerFailed { code: Code, message: String },

    /// The holder was initialized in a parent process; a forked child
    /// cannot use it.
    #[error(
        "cannot be used in a process created by fork after this client or \
         runtime was initialized; create a new client in this process"
    )]
    ForkedProcess,

    /// The client was closed and can no longer perform operations.
    #[error("the client is closed")]
    ClientClosed,

    /// An internal invariant failed; this is a bug in the library.
    #[error("internal error: {0}")]
    Internal(String),
}

impl Error {
    /// Classify a gRPC status by its code, and by its message for the codes
    /// etcd uses to report access-control failures.
    pub fn from_status(status: tonic::Status) -> Self {
        let code = Code::from(status.code());
        let message = status.message().to_string();
        match code {
            Code::Unavailable => Error::Unavailable(message),
            Code::Unauthenticated | Code::PermissionDenied => Error::AuthFailed { code, message },
            Code::InvalidArgument | Code::FailedPrecondition if is_auth_message(&message) => {
                Error::AuthFailed { code, message }
            }
            Code::InvalidArgument
            | Code::OutOfRange
            | Code::NotFound
            | Code::AlreadyExists
            | Code::FailedPrecondition
            | Code::Aborted
            | Code::ResourceExhausted
            | Code::Cancelled => Error::RequestRejected { code, message },
            Code::Unknown
            | Code::Internal
            | Code::DataLoss
            | Code::Unimplemented
            | Code::DeadlineExceeded => Error::ServerFailed { code, message },
            // A status with code OK is not an error; arriving here means the
            // transport turned something else into an error status.
            Code::Ok => Error::Internal(format!("error status carries code OK: {message}")),
        }
    }
}

/// etcd encodes some access-control failures with codes that do not say
/// "auth" (`etcdserver: user name is empty` arrives as `INVALID_ARGUMENT`),
/// so for those codes the message decides as well. Full messages, matched
/// by prefix: other `etcdserver: ...` messages are ordinary request
/// rejections.
const AUTH_MESSAGE_PREFIXES: [&str; 10] = [
    "etcdserver: user name is empty",
    "etcdserver: user not found",
    "etcdserver: user already exists",
    "etcdserver: role not found",
    "etcdserver: role already exists",
    "etcdserver: authentication failed",
    "etcdserver: permission denied",
    "etcdserver: invalid auth token",
    "etcdserver: invalid auth management",
    "etcdserver: root user does not exist",
];

fn is_auth_message(message: &str) -> bool {
    AUTH_MESSAGE_PREFIXES
        .iter()
        .any(|prefix| message.starts_with(prefix))
}

/// Exhaustive on purpose: a new variant of the client crate must not
/// compile without a decision about its user-visible class.
impl From<etcd_client::Error> for Error {
    fn from(err: etcd_client::Error) -> Self {
        match err {
            etcd_client::Error::InvalidArgs(message) => Error::InvalidArgument(message),
            etcd_client::Error::InvalidUri(err) => {
                Error::InvalidArgument(format!("invalid endpoint address: {err}"))
            }
            etcd_client::Error::IoError(err) => {
                Error::Unavailable(format!("connection to etcd failed: {err}"))
            }
            // tonic's transport error has no public constructor, so this arm
            // cannot receive a unit-test value; it is compile-checked, and
            // the integration suite exercises the Unavailable class end to end.
            etcd_client::Error::TransportError(err) => {
                Error::Unavailable(format!("transport error: {err}"))
            }
            etcd_client::Error::GRpcStatus(status) => Error::from_status(status),
            etcd_client::Error::WatchError(message) => {
                Error::Unavailable(format!("watch stream closed: {message}"))
            }
            etcd_client::Error::Utf8Error(err) => {
                Error::InvalidArgument(format!("a key or value is not valid utf-8: {err}"))
            }
            etcd_client::Error::LeaseKeepAliveError(message) => {
                Error::Unavailable(format!("lease keep-alive stream closed: {message}"))
            }
            etcd_client::Error::ElectError(message) => {
                Error::Unavailable(format!("election stream closed: {message}"))
            }
            // Same as TransportError: tonic builds this value only itself.
            etcd_client::Error::InvalidMetadataValue(err) => {
                Error::InvalidArgument(format!("invalid metadata value: {err}"))
            }
            etcd_client::Error::EndpointError(message) => {
                Error::Unavailable(format!("endpoint failure: {message}"))
            }
            etcd_client::Error::EndpointsNotManaged => {
                Error::InvalidArgument("the endpoint set is not managed by this client".to_string())
            }
            etcd_client::Error::Internal(message) => Error::Internal(message),
            // The crate's `OpenSsl` variant exists only under its
            // `tls-openssl` feature, which this workspace never enables; if
            // TLS support lands here, its mapping lands with it.
        }
    }
}

#[cfg(test)]
mod tests {
    use super::{Code, Error, is_auth_message};
    use etcd_client::Error as CrateError;

    impl Error {
        /// The class of the error, for table tests.
        fn kind(&self) -> &'static str {
            match self {
                Error::InvalidArgument(_) => "invalid_argument",
                Error::Unavailable(_) => "unavailable",
                Error::AuthFailed { .. } => "auth",
                Error::RequestRejected { .. } => "request",
                Error::ServerFailed { .. } => "server",
                Error::ForkedProcess | Error::ClientClosed => "runtime",
                Error::Internal(_) => "internal",
            }
        }
    }

    #[test]
    fn every_grpc_code_has_a_wire_name_and_a_class() {
        // (tonic code, wire name, class)
        let table: [(tonic::Code, &str, &str); 17] = [
            (tonic::Code::Ok, "OK", "internal"),
            (tonic::Code::Cancelled, "CANCELLED", "request"),
            (tonic::Code::Unknown, "UNKNOWN", "server"),
            (tonic::Code::InvalidArgument, "INVALID_ARGUMENT", "request"),
            (tonic::Code::DeadlineExceeded, "DEADLINE_EXCEEDED", "server"),
            (tonic::Code::NotFound, "NOT_FOUND", "request"),
            (tonic::Code::AlreadyExists, "ALREADY_EXISTS", "request"),
            (tonic::Code::PermissionDenied, "PERMISSION_DENIED", "auth"),
            (
                tonic::Code::ResourceExhausted,
                "RESOURCE_EXHAUSTED",
                "request",
            ),
            (
                tonic::Code::FailedPrecondition,
                "FAILED_PRECONDITION",
                "request",
            ),
            (tonic::Code::Aborted, "ABORTED", "request"),
            (tonic::Code::OutOfRange, "OUT_OF_RANGE", "request"),
            (tonic::Code::Unimplemented, "UNIMPLEMENTED", "server"),
            (tonic::Code::Internal, "INTERNAL", "server"),
            (tonic::Code::Unavailable, "UNAVAILABLE", "unavailable"),
            (tonic::Code::DataLoss, "DATA_LOSS", "server"),
            (tonic::Code::Unauthenticated, "UNAUTHENTICATED", "auth"),
        ];
        for (tonic_code, name, expected) in table {
            assert_eq!(Code::from(tonic_code).name(), name, "{tonic_code:?}");
            let err = Error::from_status(tonic::Status::new(tonic_code, "boom"));
            assert_eq!(err.kind(), expected, "{tonic_code:?}");
        }
    }

    #[test]
    fn status_errors_carry_code_and_message() {
        let err = Error::from_status(tonic::Status::new(tonic::Code::OutOfRange, "nope"));
        match err {
            Error::RequestRejected { code, message } => {
                assert_eq!(code.name(), "OUT_OF_RANGE");
                assert_eq!(message, "nope");
            }
            other => panic!("unexpected classification: {other:?}"),
        }
    }

    #[test]
    fn auth_failure_is_recognized_by_message() {
        // etcd reports this access-control failure as INVALID_ARGUMENT
        let err = Error::from_status(tonic::Status::new(
            tonic::Code::InvalidArgument,
            "etcdserver: user name is empty",
        ));
        assert!(matches!(err, Error::AuthFailed { .. }));
        // a prefix match only: other etcdserver messages stay rejections
        let err = Error::from_status(tonic::Status::new(
            tonic::Code::InvalidArgument,
            "etcdserver: key not found",
        ));
        assert!(matches!(err, Error::RequestRejected { .. }));
        assert!(is_auth_message("etcdserver: permission denied"));
        assert!(!is_auth_message("etcdserver: too many requests"));
    }

    #[test]
    fn every_constructible_crate_variant_maps_to_a_class() {
        // the deliberately invalid literal is the point of this error value
        #[allow(invalid_from_utf8)]
        let utf8_err = std::str::from_utf8(&[0xff]).unwrap_err();
        let uri_err = "http://a b".parse::<http::Uri>().unwrap_err();
        // (crate error, class)
        let table: [(CrateError, &str); 11] = [
            (CrateError::InvalidArgs("x".into()), "invalid_argument"),
            (
                CrateError::IoError(std::io::Error::new(
                    std::io::ErrorKind::ConnectionRefused,
                    "x",
                )),
                "unavailable",
            ),
            (
                CrateError::GRpcStatus(tonic::Status::new(tonic::Code::Unavailable, "down")),
                "unavailable",
            ),
            (CrateError::WatchError("x".into()), "unavailable"),
            (CrateError::LeaseKeepAliveError("x".into()), "unavailable"),
            (CrateError::ElectError("x".into()), "unavailable"),
            (CrateError::EndpointError("x".into()), "unavailable"),
            (CrateError::Utf8Error(utf8_err), "invalid_argument"),
            (CrateError::InvalidUri(uri_err), "invalid_argument"),
            (CrateError::EndpointsNotManaged, "invalid_argument"),
            (CrateError::Internal("x".into()), "internal"),
        ];
        for (err, expected) in table {
            let mapped: Error = err.into();
            assert_eq!(mapped.kind(), expected, "case {expected}");
        }
        // TransportError and InvalidMetadataValue are built by tonic itself
        // (no public constructor), their arms in `From` are exhaustive and
        // compile-checked; the Unavailable class is exercised end to end in
        // the integration suite.
    }

    #[test]
    fn library_state_errors_form_the_runtime_class() {
        assert_eq!(Error::ForkedProcess.kind(), "runtime");
        assert_eq!(Error::ClientClosed.kind(), "runtime");
    }
}
