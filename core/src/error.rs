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
#[derive(Debug, Clone, thiserror::Error)]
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

    /// The lease is gone: it expired or was revoked, and etcd refused the
    /// request because of it. Kept apart from the other `NOT_FOUND`
    /// rejections: the holder of a lease must react to losing it (stop),
    /// while other refusals mean "fix the request".
    #[error("lease expired: {message}")]
    LeaseExpired { message: String },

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

    /// The watch stream was cut by the network or closed by etcd after it
    /// was confirmed. The consumer resumes with a fresh watch starting at
    /// `resume_revision`: every change after the last delivered one.
    #[error("watch stream interrupted: {message} (resume from revision {resume_revision})")]
    WatchInterrupted {
        resume_revision: i64,
        message: String,
    },

    /// etcd cancelled the watcher because the requested history is already
    /// compacted — at creation, or later, when the watcher cannot keep up.
    /// The caller must re-read the state; resuming with the same revision
    /// would fail the same way.
    #[error(
        "watch compacted: etcd reported the minimum available revision \
         {compact_revision}: {reason}"
    )]
    WatchCompacted {
        compact_revision: i64,
        reason: String,
    },

    /// etcd cancelled the watcher for a reason other than compaction.
    #[error("watch cancelled by etcd: {reason}")]
    WatchCancelled { reason: String },

    /// An internal invariant failed; this is a bug in the library.
    #[error("internal error: {0}")]
    Internal(String),
}

impl Error {
    /// Classify a gRPC status by its code, and by its message for the codes
    /// etcd uses to report access-control failures.
    pub fn from_status(status: tonic::Status) -> Self {
        // A transport error inside the status chain means the call never
        // reached etcd's protocol layer: the connection broke at TLS — a
        // rejected client certificate arrives this way, its alert is sent
        // after the TLS 1.3 handshake completed. Map it to the network
        // class with the deep cause instead of a bare "transport error".
        let mut source = std::error::Error::source(&status);
        while let Some(err) = source {
            if err.downcast_ref::<tonic::transport::Error>().is_some() {
                return Error::Unavailable(deepest_cause(&status));
            }
            source = err.source();
        }
        let code = Code::from(status.code());
        let message = status.message().to_string();
        // A member being removed answers "raft: stopped" while its
        // process is still shutting down: it no longer serves requests,
        // which is a network failure, not a server bug.
        if code == Code::Unknown && message.starts_with("raft: stopped") {
            return Error::Unavailable(message);
        }
        match code {
            Code::Unavailable => Error::Unavailable(message),
            Code::Unauthenticated | Code::PermissionDenied => Error::AuthFailed { code, message },
            Code::InvalidArgument | Code::FailedPrecondition | Code::Unknown
                if is_auth_message(&message) =>
            {
                Error::AuthFailed { code, message }
            }
            Code::NotFound if is_lease_message(&message) => Error::LeaseExpired { message },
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

    /// True when the error means the connection to etcd went away: the
    /// transport class, or a status code tonic reports transport failures
    /// under (observed: an h2 read error arrives as `UNKNOWN`), with the
    /// message carrying a transport prefix. Verified against etcd 3.5:
    /// stopping the server mid-watch yields `UNKNOWN` "h2 protocol error:
    /// error reading a body from connection", while a fresh unary call
    /// yields the plain `UNAVAILABLE` of a refused connection.
    ///
    /// Anything else — for example an oversized response frame reported as
    /// `OUT_OF_RANGE` — ends the stream with its own error instead: a
    /// resume would hit the same message again.
    pub fn is_disconnect(&self) -> bool {
        match self {
            Error::Unavailable(_) => true,
            Error::ServerFailed { code, message } => {
                matches!(
                    code,
                    Code::Unknown | Code::Internal | Code::Unavailable | Code::DeadlineExceeded
                ) && TRANSPORT_MESSAGE_PREFIXES
                    .iter()
                    .any(|prefix| message.starts_with(prefix))
            }
            _ => false,
        }
    }
}

/// Message prefixes tonic uses to describe transport-level failures.
const TRANSPORT_MESSAGE_PREFIXES: [&str; 4] = [
    "transport error",
    "h2 protocol error",
    "error reading a body from connection",
    "connection error",
];

/// etcd encodes some access-control failures with codes that do not say
/// "auth" (`etcdserver: user name is empty` arrives as `INVALID_ARGUMENT`),
/// so for those codes the message decides as well. Verified message texts
/// of etcd 3.5.36, matched by prefix; management refusals ("user name
/// already exists", "role name not found", "invalid auth management",
/// "root user does not exist") are deliberately absent: a refused request
/// is a `RequestRejected`, not an identity failure. The maintenance calls
/// are refused differently from data calls: without the `root` role with
/// `UNKNOWN` "auth: permission denied", without an identity with `UNKNOWN`
/// "auth: user name is empty".
const AUTH_MESSAGE_PREFIXES: [&str; 7] = [
    "etcdserver: user name is empty",
    "etcdserver: authentication failed",
    "etcdserver: revision of auth store is old",
    "etcdserver: authentication is not enabled",
    "auth: authentication failed",
    "auth: permission denied",
    "auth: user name is empty",
];

fn is_auth_message(message: &str) -> bool {
    AUTH_MESSAGE_PREFIXES
        .iter()
        .any(|prefix| message.starts_with(prefix))
}

/// The token etcd issued to this client is not accepted any more: expired
/// after an idle period, lost in a server restart or an auth toggle
/// (`UNAUTHENTICATED` "invalid auth token"), or stale after an access-store
/// change in the JWT mode (`INVALID_ARGUMENT` "revision of auth store is
/// old"). With credentials on file the caller may re-authenticate and
/// retry once.
pub(crate) fn is_stale_token(error: &Error) -> bool {
    match error {
        Error::AuthFailed {
            code: Code::Unauthenticated,
            ..
        } => true,
        Error::AuthFailed {
            code: Code::InvalidArgument,
            message,
        } => message.starts_with("etcdserver: revision of auth store is old"),
        _ => false,
    }
}

/// etcd names a missing lease with this full message (`ErrGRPCLeaseNotFound`
/// on the server, unchanged since 3.0); keep-alive reports a missing lease
/// with the same words without the server prefix.
const LEASE_MESSAGE_PREFIX: &str = "etcdserver: requested lease not found";
const LEASE_KEEP_ALIVE_GONE: &str = "lease not found";

/// The text of the deepest cause in an error's source chain. tonic's own
/// Display is a bare "transport error"; the reason lives deeper.
fn deepest_cause(error: &(dyn std::error::Error + 'static)) -> String {
    let mut error = error;
    while let Some(source) = std::error::Error::source(error) {
        error = source;
    }
    error.to_string()
}

/// Translate a rejected TLS configuration into the argument error it is:
/// the crate builds its TLS connector inside `connect`, before any network
/// round trip, so every failure of this shape is a local setup mistake.
/// The cause texts are those of tonic 0.14 (rustls beneath it), pinned by
/// `Cargo.lock` and covered by the unit-test table.
fn translate_tls_configuration(cause: &str) -> Error {
    let message = if cause.contains("invalid dns name") {
        "`server_name` must be a DNS name or an IP address, without a port".to_string()
    } else if cause.contains("Error parsing TLS certificate.") {
        "the CA certificate or the client certificate is not valid PEM".to_string()
    } else if cause.contains("Error parsing TLS private key") {
        "the client key is not a valid PEM private key (PKCS#8, PKCS#1 or SEC1)".to_string()
    } else if cause.contains("KeyMismatch") {
        "the client key does not match the client certificate".to_string()
    } else if cause.contains("no native certs found") {
        "the system has no CA certificates: pass `ca_cert`".to_string()
    } else {
        format!("TLS configuration was rejected: {cause}")
    };
    Error::InvalidArgument(message)
}

fn is_lease_message(message: &str) -> bool {
    message.starts_with(LEASE_MESSAGE_PREFIX)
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
            // The crate builds its TLS connector inside `connect`, so this
            // variant carries a rejected TLS configuration (a bad
            // `server_name`, an unparsable key, a key that does not match
            // the certificate, missing system roots) — an argument error,
            // not a network failure. Real transport breaks report gRPC
            // statuses, which `from_status` handles.
            etcd_client::Error::TransportError(err) => {
                translate_tls_configuration(&deepest_cause(&err))
            }
            etcd_client::Error::GRpcStatus(status) => Error::from_status(status),
            etcd_client::Error::WatchError(message) => {
                Error::Unavailable(format!("watch stream closed: {message}"))
            }
            etcd_client::Error::Utf8Error(err) => {
                Error::InvalidArgument(format!("a key or value is not valid utf-8: {err}"))
            }
            etcd_client::Error::LeaseKeepAliveError(message) => {
                // The crate reports a missing lease through this variant with
                // the words "lease not found" — the same loss of a lease as
                // a `NOT_FOUND` status, not a dead etcd.
                if message.starts_with(LEASE_KEEP_ALIVE_GONE) {
                    Error::LeaseExpired { message }
                } else {
                    Error::Unavailable(format!("lease keep-alive stream closed: {message}"))
                }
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
            // `tls-openssl` feature, which this workspace does not enable
            // (TLS goes through rustls); if that ever changes, its mapping
            // lands here.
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
                Error::LeaseExpired { .. } => "lease_expired",
                Error::ServerFailed { .. } => "server",
                Error::WatchInterrupted { .. } => "watch_interrupted",
                Error::WatchCompacted { .. } => "watch_compacted",
                Error::WatchCancelled { .. } => "watch_cancelled",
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
    fn maintenance_refusals_without_rights_are_auth_failures() {
        // etcd refuses defragmentation, snapshot and hash of a caller
        // without the `root` role with UNKNOWN "auth: permission denied",
        // and of a caller without an identity with UNKNOWN "auth: user
        // name is empty" (both verified against 3.5.36): identity
        // failures, not server bugs.
        for text in ["auth: permission denied", "auth: user name is empty"] {
            let err = Error::from_status(tonic::Status::new(tonic::Code::Unknown, text));
            match err {
                Error::AuthFailed { code, message } => {
                    assert_eq!(code.name(), "UNKNOWN");
                    assert_eq!(message, text);
                }
                other => panic!("unexpected classification of {text:?}: {other:?}"),
            }
        }
    }

    #[test]
    fn a_removed_member_answers_unavailable() {
        // A member just removed from the cluster answers "raft: stopped"
        // for the couple of seconds its process takes to exit: the
        // address no longer serves requests, which is a network failure.
        let err = Error::from_status(tonic::Status::new(tonic::Code::Unknown, "raft: stopped"));
        match &err {
            Error::Unavailable(message) => assert_eq!(message, "raft: stopped"),
            other => panic!("unexpected classification: {other:?}"),
        }
        assert!(err.is_disconnect());
        // Any other UNKNOWN text stays a server failure, as before.
        let err = Error::from_status(tonic::Status::new(tonic::Code::Unknown, "raft: stopping"));
        assert!(matches!(err, Error::ServerFailed { .. }), "got {err:?}");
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
        assert!(is_auth_message("etcdserver: revision of auth store is old"));
        assert!(!is_auth_message("etcdserver: too many requests"));
    }

    #[test]
    fn etcd_3_5_auth_texts_classify_per_the_decision_table() {
        // (text, gRPC code, class) — every access-control message etcd
        // 3.5.36 sends, verified against the server.
        let table: [(&str, tonic::Code, &str); 19] = [
            (
                "etcdserver: user name is empty",
                tonic::Code::InvalidArgument,
                "auth",
            ),
            (
                "etcdserver: authentication failed, invalid user ID or password",
                tonic::Code::InvalidArgument,
                "auth",
            ),
            (
                "etcdserver: revision of auth store is old",
                tonic::Code::InvalidArgument,
                "auth",
            ),
            (
                "etcdserver: authentication is not enabled",
                tonic::Code::FailedPrecondition,
                "auth",
            ),
            (
                "auth: authentication failed, password was given for no password user",
                tonic::Code::Unknown,
                "auth",
            ),
            (
                "etcdserver: invalid auth token",
                tonic::Code::Unauthenticated,
                "auth",
            ),
            (
                "etcdserver: permission denied",
                tonic::Code::PermissionDenied,
                "auth",
            ),
            (
                "etcdserver: invalid auth management",
                tonic::Code::InvalidArgument,
                "request",
            ),
            (
                "etcdserver: root user does not exist",
                tonic::Code::FailedPrecondition,
                "request",
            ),
            (
                "etcdserver: user name already exists",
                tonic::Code::FailedPrecondition,
                "request",
            ),
            (
                "etcdserver: user name not found",
                tonic::Code::FailedPrecondition,
                "request",
            ),
            (
                "etcdserver: role name already exists",
                tonic::Code::FailedPrecondition,
                "request",
            ),
            (
                "etcdserver: role name not found",
                tonic::Code::FailedPrecondition,
                "request",
            ),
            (
                "etcdserver: role is not granted to the user",
                tonic::Code::FailedPrecondition,
                "request",
            ),
            (
                "etcdserver: permission is not granted to the role",
                tonic::Code::FailedPrecondition,
                "request",
            ),
            (
                "etcdserver: role name is empty",
                tonic::Code::InvalidArgument,
                "request",
            ),
            (
                "etcdserver: permission not given",
                tonic::Code::InvalidArgument,
                "request",
            ),
            (
                "etcdserver: root user does not have root role",
                tonic::Code::FailedPrecondition,
                "request",
            ),
            (
                "etcdserver: key not found",
                tonic::Code::InvalidArgument,
                "request",
            ),
        ];
        for (text, code, expected) in table {
            let err = Error::from_status(tonic::Status::new(code, text));
            assert_eq!(err.kind(), expected, "{text}");
        }
    }

    #[test]
    fn stale_token_is_the_two_renewable_failures() {
        // Expired after an idle period, lost in a restart or an auth toggle.
        let err = Error::from_status(tonic::Status::new(
            tonic::Code::Unauthenticated,
            "etcdserver: invalid auth token",
        ));
        assert!(super::is_stale_token(&err));
        // Stale after an access-store change in the JWT mode.
        let err = Error::from_status(tonic::Status::new(
            tonic::Code::InvalidArgument,
            "etcdserver: revision of auth store is old",
        ));
        assert!(super::is_stale_token(&err));
        // Wrong credentials are terminal, not renewable.
        let err = Error::from_status(tonic::Status::new(
            tonic::Code::InvalidArgument,
            "etcdserver: authentication failed, invalid user ID or password",
        ));
        assert!(!super::is_stale_token(&err));
        // A request without a token is a configuration error.
        let err = Error::from_status(tonic::Status::new(
            tonic::Code::InvalidArgument,
            "etcdserver: user name is empty",
        ));
        assert!(!super::is_stale_token(&err));
        // Permission and network failures are terminal.
        let err = Error::from_status(tonic::Status::new(
            tonic::Code::PermissionDenied,
            "etcdserver: permission denied",
        ));
        assert!(!super::is_stale_token(&err));
        assert!(!super::is_stale_token(&Error::Unavailable("down".into())));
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
    fn a_missing_lease_is_its_own_class() {
        // etcd refuses put/revoke for a missing lease with that exact text
        let err = Error::from_status(tonic::Status::new(
            tonic::Code::NotFound,
            "etcdserver: requested lease not found",
        ));
        assert!(matches!(err, Error::LeaseExpired { .. }));
        // other NOT_FOUND reasons stay ordinary rejections
        let err = Error::from_status(tonic::Status::new(
            tonic::Code::NotFound,
            "etcdserver: key not found",
        ));
        assert!(matches!(err, Error::RequestRejected { .. }));
        // the crate reports a missing lease at keep-alive with its own text
        let err: Error = CrateError::LeaseKeepAliveError("lease not found".into()).into();
        match err {
            Error::LeaseExpired { message } => assert_eq!(message, "lease not found"),
            other => panic!("unexpected classification: {other:?}"),
        }
        // any other keep-alive failure is still a dead connection
        let err: Error = CrateError::LeaseKeepAliveError("stream reset".into()).into();
        assert!(matches!(err, Error::Unavailable(_)));
    }

    #[test]
    fn library_state_errors_form_the_runtime_class() {
        assert_eq!(Error::ForkedProcess.kind(), "runtime");
        assert_eq!(Error::ClientClosed.kind(), "runtime");
    }

    /// A genuine `tonic::transport::Error`: building a TLS connector from a
    /// `server_name` with a port fails inside `Endpoint::tls_config`, the
    /// same way `etcd-client` fails inside `connect`.
    fn a_real_tls_configuration_error() -> tonic::transport::Error {
        tonic::transport::Endpoint::from_shared("https://etcd.internal:2379")
            .expect("a parsable endpoint")
            .tls_config(tonic::transport::ClientTlsConfig::new().domain_name("etcd.internal:2379"))
            .expect_err("a name with a port is rejected")
    }

    #[test]
    fn a_transport_error_is_the_tls_configuration_rejected() {
        let err: Error = CrateError::TransportError(a_real_tls_configuration_error()).into();
        match err {
            Error::InvalidArgument(message) => {
                assert!(message.contains("`server_name`"), "{message}");
            }
            other => panic!("unexpected classification: {other:?}"),
        }
    }

    #[test]
    fn tls_configuration_causes_translate_to_argument_errors() {
        let table: [(&str, &str); 6] = [
            (
                "invalid dns name",
                "`server_name` must be a DNS name or an IP address, without a port",
            ),
            (
                "Error parsing TLS certificate.",
                "the CA certificate or the client certificate is not valid PEM",
            ),
            (
                "Error parsing TLS private key - no RSA or PKCS8-encoded keys found.",
                "the client key is not a valid PEM private key (PKCS#8, PKCS#1 or SEC1)",
            ),
            (
                "keys may not be consistent: KeyMismatch",
                "the client key does not match the client certificate",
            ),
            (
                "no native certs found",
                "the system has no CA certificates: pass `ca_cert`",
            ),
            (
                "something else entirely",
                "TLS configuration was rejected: something else entirely",
            ),
        ];
        for (cause, expected) in table {
            match super::translate_tls_configuration(cause) {
                Error::InvalidArgument(message) => assert_eq!(message, expected),
                other => panic!("unexpected classification for {cause:?}: {other:?}"),
            }
        }
    }

    #[test]
    fn a_status_with_a_transport_error_in_its_chain_is_unavailable() {
        // The shape of a rejected client certificate: an UNKNOWN status
        // whose source chain carries the transport error, with the TLS
        // alert at the bottom of it.
        let transport = a_real_tls_configuration_error();
        let status = tonic::Status::from_error(Box::new(transport));
        assert_eq!(status.code(), tonic::Code::Unknown);
        match Error::from_status(status) {
            Error::Unavailable(message) => assert_eq!(message, "invalid dns name"),
            other => panic!("unexpected classification: {other:?}"),
        }
    }

    #[test]
    fn a_status_without_a_transport_error_keeps_its_class() {
        // A plain server-side UNKNOWN: no transport error in the chain.
        let err = Error::from_status(tonic::Status::new(
            tonic::Code::Unknown,
            "etcdserver: something else",
        ));
        assert_eq!(err.kind(), "server");
    }

    #[test]
    fn is_disconnect_matches_the_transport_shapes() {
        // (error, is a disconnect?)
        let table: [(Error, bool); 11] = [
            // The transport class is always a disconnect.
            (Error::Unavailable("tcp connect error".into()), true),
            // tonic reports the h2 read failure as UNKNOWN with that text.
            (
                Error::ServerFailed {
                    code: Code::Unknown,
                    message: "h2 protocol error: error reading a body from connection".into(),
                },
                true,
            ),
            (
                Error::ServerFailed {
                    code: Code::Internal,
                    message: "transport error".into(),
                },
                true,
            ),
            (
                Error::ServerFailed {
                    code: Code::DeadlineExceeded,
                    message: "error reading a body from connection".into(),
                },
                true,
            ),
            (
                Error::ServerFailed {
                    code: Code::Unavailable,
                    message: "transport error".into(),
                },
                true,
            ),
            // A server failure without a transport prefix is a real failure.
            (
                Error::ServerFailed {
                    code: Code::Unknown,
                    message: "etcdserver: something else".into(),
                },
                false,
            ),
            (
                Error::ServerFailed {
                    code: Code::DataLoss,
                    message: "transport error".into(),
                },
                false,
            ),
            // A response over the decode limit is not a disconnect: a resume
            // would hit the same frame.
            (
                Error::RequestRejected {
                    code: Code::OutOfRange,
                    message: "Received message larger than max".into(),
                },
                false,
            ),
            // A gone lease is not a disconnect: etcd answered.
            (
                Error::LeaseExpired {
                    message: "x".into(),
                },
                false,
            ),
            (
                Error::WatchInterrupted {
                    resume_revision: 1,
                    message: "x".into(),
                },
                false,
            ),
            (Error::ClientClosed, false),
        ];
        for (err, expected) in table {
            assert_eq!(err.is_disconnect(), expected, "{err:?}");
        }
    }

    #[test]
    fn watch_outcomes_carry_their_data_and_clone() {
        let interrupted = Error::WatchInterrupted {
            resume_revision: 42,
            message: "gone".into(),
        };
        let again = interrupted.clone();
        match again {
            Error::WatchInterrupted {
                resume_revision,
                message,
            } => {
                assert_eq!(resume_revision, 42);
                assert_eq!(message, "gone");
                assert!(interrupted.to_string().contains("42"));
            }
            other => panic!("unexpected classification: {other:?}"),
        }
        let compacted = Error::WatchCompacted {
            compact_revision: 30,
            reason: "etcdserver: mvcc: required revision has been compacted".into(),
        };
        assert_eq!(compacted.kind(), "watch_compacted");
        assert!(compacted.to_string().contains("30"));
        let cancelled = Error::WatchCancelled {
            reason: "no reason given".into(),
        };
        assert_eq!(cancelled.kind(), "watch_cancelled");
    }
}
