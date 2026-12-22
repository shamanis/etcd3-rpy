"""The etcd error table and the client error classes.

Ported from etcd3-py (``etcd3/errors/go_etcd_rpctypes_error.py``),
which mirrors ``etcdserver/api/v3rpc/rpctypes/error.go`` — the table
of server errors and the ``Err*`` classes the old code catches.

One addition against etcd3-py: every ``Err*`` class also inherits the
native class of its gRPC code, so old ``except etcd3.errors.Err*``
clauses and new ``except EtcdRequestError`` clauses catch the same
exception. The attribute semantics are upstream's: ``code`` and
``error`` are static (from the table), ``codeText`` names the passed
code, ``status`` is the HTTP status passed by the gateway path — or
``None`` when the exception is raised without one.
"""

from .go_grpc_codes import GRPCCode, codeText
from .go_grpc_gateway_errors import HTTPStatusFromCode

__all__ = [
    "Etcd3Exception",
    "errStringToClientError",
    "ErrUnknownError",
    "Error",
]

# --- the server-side table: (gRPC code, message text) -------------------

ErrGRPCEmptyKey = GRPCCode.InvalidArgument, "etcdserver: key is not provided"
ErrGRPCKeyNotFound = GRPCCode.InvalidArgument, "etcdserver: key not found"
ErrGRPCValueProvided = GRPCCode.InvalidArgument, "etcdserver: value is provided"
ErrGRPCLeaseProvided = GRPCCode.InvalidArgument, "etcdserver: lease is provided"
ErrGRPCTooManyOps = GRPCCode.InvalidArgument, "etcdserver: too many operations in txn request"
ErrGRPCDuplicateKey = GRPCCode.InvalidArgument, "etcdserver: duplicate key given in txn request"
ErrGRPCCompacted = GRPCCode.OutOfRange, "etcdserver: mvcc: required revision has been compacted"
ErrGRPCFutureRev = GRPCCode.OutOfRange, "etcdserver: mvcc: required revision is a future revision"
ErrGRPCNoSpace = GRPCCode.ResourceExhausted, "etcdserver: mvcc: database space exceeded"

ErrGRPCLeaseNotFound = GRPCCode.NotFound, "etcdserver: requested lease not found"
ErrGRPCLeaseExist = GRPCCode.FailedPrecondition, "etcdserver: lease already exists"
ErrGRPCLeaseTTLTooLarge = GRPCCode.OutOfRange, "etcdserver: too large lease TTL"

ErrGRPCMemberExist = GRPCCode.FailedPrecondition, "etcdserver: member ID already exist"
ErrGRPCPeerURLExist = GRPCCode.FailedPrecondition, "etcdserver: Peer URLs already exists"
ErrGRPCMemberNotEnoughStarted = (
    GRPCCode.FailedPrecondition,
    "etcdserver: re-configuration failed due to not enough started members",
)
ErrGRPCMemberBadURLs = GRPCCode.InvalidArgument, "etcdserver: given member URLs are invalid"
ErrGRPCMemberNotFound = GRPCCode.NotFound, "etcdserver: member not found"

ErrGRPCRequestTooLarge = GRPCCode.InvalidArgument, "etcdserver: request is too large"
ErrGRPCRequestTooManyRequests = GRPCCode.ResourceExhausted, "etcdserver: too many requests"

ErrGRPCRootUserNotExist = GRPCCode.FailedPrecondition, "etcdserver: root user does not exist"
ErrGRPCRootRoleNotExist = GRPCCode.FailedPrecondition, "etcdserver: root user does not have root role"
ErrGRPCUserAlreadyExist = GRPCCode.FailedPrecondition, "etcdserver: user name already exists"
ErrGRPCUserEmpty = GRPCCode.InvalidArgument, "etcdserver: user name is empty"
ErrGRPCUserNotFound = GRPCCode.FailedPrecondition, "etcdserver: user name not found"
ErrGRPCRoleAlreadyExist = GRPCCode.FailedPrecondition, "etcdserver: role name already exists"
ErrGRPCRoleNotFound = GRPCCode.FailedPrecondition, "etcdserver: role name not found"
ErrGRPCAuthFailed = (
    GRPCCode.InvalidArgument,
    "etcdserver: authentication failed, invalid user ID or password",
)
ErrGRPCPermissionDenied = GRPCCode.PermissionDenied, "etcdserver: permission denied"
ErrGRPCRoleNotGranted = GRPCCode.FailedPrecondition, "etcdserver: role is not granted to the user"
ErrGRPCPermissionNotGranted = (
    GRPCCode.FailedPrecondition,
    "etcdserver: permission is not granted to the role",
)
ErrGRPCAuthNotEnabled = GRPCCode.FailedPrecondition, "etcdserver: authentication is not enabled"
ErrGRPCInvalidAuthToken = GRPCCode.Unauthenticated, "etcdserver: invalid auth token"
ErrGRPCInvalidAuthMgmt = GRPCCode.InvalidArgument, "etcdserver: invalid auth management"

ErrGRPCNoLeader = GRPCCode.Unavailable, "etcdserver: no leader"
ErrGRPCNotLeader = GRPCCode.FailedPrecondition, "etcdserver: not leader"
ErrGRPCNotCapable = GRPCCode.Unavailable, "etcdserver: not capable"
ErrGRPCStopped = GRPCCode.Unavailable, "etcdserver: server stopped"
ErrGRPCTimeout = GRPCCode.Unavailable, "etcdserver: request timed out"
ErrGRPCTimeoutDueToLeaderFail = (
    GRPCCode.Unavailable,
    "etcdserver: request timed out, possibly due to previous leader failure",
)
ErrGRPCTimeoutDueToConnectionLost = (
    GRPCCode.Unavailable,
    "etcdserver: request timed out, possibly due to connection lost",
)
ErrGRPCUnhealthy = GRPCCode.Unavailable, "etcdserver: unhealthy cluster"
ErrGRPCCorrupt = GRPCCode.DataLoss, "etcdserver: corrupt cluster"

# --- the native classes of the gRPC codes -------------------------------

# Imported lazily at call time: the etcd3_rpy module must be importable
# even when this module is loaded before the extension is ready.
_NATIVE_CLASSES: dict[int, str] = {
    # code -> the attribute of etcd3_rpy.exceptions
    3: "EtcdRequestError",
    5: "EtcdRequestError",
    7: "EtcdAuthFailed",
    8: "EtcdRequestError",
    9: "EtcdRequestError",
    11: "EtcdRequestError",
    14: "EtcdUnavailable",
    15: "EtcdServerError",
    16: "EtcdAuthFailed",
}

# Auth-table members whose text classifies them beyond their code.
_AUTH_TEXTS = frozenset(
    (
        ErrGRPCAuthFailed[1],
        ErrGRPCUserEmpty[1],
        ErrGRPCPermissionDenied[1],
        ErrGRPCAuthNotEnabled[1],
        ErrGRPCInvalidAuthToken[1],
    )
)


def _native_class(code: int, error: str) -> "type[Exception]":
    """The native class this error also inherits: by code, or the auth
    class for the auth-table texts whose code is InvalidArgument."""
    from etcd3_rpy import exceptions as _native

    if code == GRPCCode.InvalidArgument and error in _AUTH_TEXTS:
        return _native.EtcdAuthFailed
    if code == GRPCCode.NotFound and "lease" in error:
        return _native.EtcdLeaseExpired
    name = _NATIVE_CLASSES.get(code)
    if name is None:
        return _native.EtcdRequestError
    return getattr(_native, name)  # type: ignore[no-any-return]


# --- the client-side classes --------------------------------------------


class Etcd3Exception(Exception):
    """The base of the layer's exception tree, as upstream's."""


def Error(err: "tuple[int, str]", name: str) -> "type[Etcd3Exception]":
    """Build one ``Err*`` class from a table entry.

    The class carries the upstream attributes and inherits the native
    class of its code, so both the old and the new names catch it.
    """

    code, error = err

    class ClientError(Etcd3Exception, _native_class(code, error)):  # type: ignore[misc]
        def __init__(
            self,
            error: "str | None" = None,
            code: "int | None" = None,
            status: "int | None" = None,
            response: "object | None" = None,
        ) -> None:
            self.code = err[0]
            self.error = err[1]
            self.codeText = codeText[code] if code else None
            self.status = status
            self.response = response
            # Exception.__init__, not super(): the native classes in the
            # MRO take (code, message) and would reject these attrs.
            Exception.__init__(self)

        def __repr__(self) -> str:
            return "<%s error:'%s', code:%s>" % (
                self.__class__.__name__,
                self.error,
                self.code,
            )

        __str__ = __repr__

        def as_dict(self) -> "dict[str, object]":
            return {
                "error": self.error,
                "code": self.code,
                "codeText": self.codeText,
                "status": self.status,
            }

    ClientError.__name__ = name
    return ClientError


ErrEmptyKey = Error(ErrGRPCEmptyKey, "ErrEmptyKey")
ErrKeyNotFound = Error(ErrGRPCKeyNotFound, "ErrKeyNotFound")
ErrValueProvided = Error(ErrGRPCValueProvided, "ErrValueProvided")
ErrLeaseProvided = Error(ErrGRPCLeaseProvided, "ErrLeaseProvided")
ErrTooManyOps = Error(ErrGRPCTooManyOps, "ErrTooManyOps")
ErrDuplicateKey = Error(ErrGRPCDuplicateKey, "ErrDuplicateKey")
ErrCompacted = Error(ErrGRPCCompacted, "ErrCompacted")
ErrFutureRev = Error(ErrGRPCFutureRev, "ErrFutureRev")
ErrNoSpace = Error(ErrGRPCNoSpace, "ErrNoSpace")

ErrLeaseNotFound = Error(ErrGRPCLeaseNotFound, "ErrLeaseNotFound")
ErrLeaseExist = Error(ErrGRPCLeaseExist, "ErrLeaseExist")
ErrLeaseTTLTooLarge = Error(ErrGRPCLeaseTTLTooLarge, "ErrLeaseTTLTooLarge")

ErrMemberExist = Error(ErrGRPCMemberExist, "ErrMemberExist")
ErrPeerURLExist = Error(ErrGRPCPeerURLExist, "ErrPeerURLExist")
ErrMemberNotEnoughStarted = Error(ErrGRPCMemberNotEnoughStarted, "ErrMemberNotEnoughStarted")
ErrMemberBadURLs = Error(ErrGRPCMemberBadURLs, "ErrMemberBadURLs")
ErrMemberNotFound = Error(ErrGRPCMemberNotFound, "ErrMemberNotFound")

ErrRequestTooLarge = Error(ErrGRPCRequestTooLarge, "ErrRequestTooLarge")
ErrTooManyRequests = Error(ErrGRPCRequestTooManyRequests, "ErrTooManyRequests")

ErrRootUserNotExist = Error(ErrGRPCRootUserNotExist, "ErrRootUserNotExist")
ErrRootRoleNotExist = Error(ErrGRPCRootRoleNotExist, "ErrRootRoleNotExist")
ErrUserAlreadyExist = Error(ErrGRPCUserAlreadyExist, "ErrUserAlreadyExist")
ErrUserEmpty = Error(ErrGRPCUserEmpty, "ErrUserEmpty")
ErrUserNotFound = Error(ErrGRPCUserNotFound, "ErrUserNotFound")
ErrRoleAlreadyExist = Error(ErrGRPCRoleAlreadyExist, "ErrRoleAlreadyExist")
ErrRoleNotFound = Error(ErrGRPCRoleNotFound, "ErrRoleNotFound")
ErrAuthFailed = Error(ErrGRPCAuthFailed, "ErrAuthFailed")
ErrPermissionDenied = Error(ErrGRPCPermissionDenied, "ErrPermissionDenied")
ErrRoleNotGranted = Error(ErrGRPCRoleNotGranted, "ErrRoleNotGranted")
ErrPermissionNotGranted = Error(ErrGRPCPermissionNotGranted, "ErrPermissionNotGranted")
ErrAuthNotEnabled = Error(ErrGRPCAuthNotEnabled, "ErrAuthNotEnabled")
ErrInvalidAuthToken = Error(ErrGRPCInvalidAuthToken, "ErrInvalidAuthToken")
ErrInvalidAuthMgmt = Error(ErrGRPCInvalidAuthMgmt, "ErrInvalidAuthMgmt")

ErrNoLeader = Error(ErrGRPCNoLeader, "ErrNoLeader")
ErrNotLeader = Error(ErrGRPCNotLeader, "ErrNotLeader")
ErrNotCapable = Error(ErrGRPCNotCapable, "ErrNotCapable")
ErrStopped = Error(ErrGRPCStopped, "ErrStopped")
ErrTimeout = Error(ErrGRPCTimeout, "ErrTimeout")
ErrTimeoutDueToLeaderFail = Error(ErrGRPCTimeoutDueToLeaderFail, "ErrTimeoutDueToLeaderFail")
ErrTimeoutDueToConnectionLost = Error(
    ErrGRPCTimeoutDueToConnectionLost, "ErrTimeoutDueToConnectionLost"
)
ErrUnhealthy = Error(ErrGRPCUnhealthy, "ErrUnhealthy")
ErrCorrupt = Error(ErrGRPCCorrupt, "ErrCorrupt")


class ErrUnknownError(Etcd3Exception):
    """A server error whose text is not in the table.

    Not exported as a module attribute — upstream keeps it reachable
    through :func:`get_client_error` and this module. The instance of
    this name that the layer actually raises is built by
    :func:`unknown_error_class`, which mixes in the native class of the
    answer so the new names catch it too.
    """

    code = GRPCCode.Unknown
    codeText = codeText[GRPCCode.Unknown]
    status = None
    response = None

    def __init__(
        self, error: str, code: "int | None" = None, status: "int | None" = None, response: "object | None" = None
    ) -> None:
        self.error = error.strip()
        if code is not None:
            self.code = code
            self.codeText = codeText[code]
        if status is not None:
            self.status = status
        self.response = response
        # Exception.__init__: the mixed-in native class would reject
        # these attributes.
        Exception.__init__(self, self.error)

    def __repr__(self) -> str:
        return "<%s error:'%s', code:%s>" % (self.__class__.__name__, self.error, self.code)

    __str__ = __repr__

    def as_dict(self) -> "dict[str, object]":
        return {
            "error": self.error,
            "code": self.code,
            "codeText": self.codeText,
            "status": self.status,
        }


_UNKNOWN_CLASSES: "dict[str, type[ErrUnknownError]]" = {}


def unknown_error_class(native: "type[Exception]") -> "type[ErrUnknownError]":
    """The per-native-class ``ErrUnknownError`` that also inherits it."""
    name = "ErrUnknownError_" + native.__name__
    cached = _UNKNOWN_CLASSES.get(name)
    if cached is not None:
        return cached

    class DynamicError(ErrUnknownError, native):  # type: ignore[misc,valid-type]
        pass

    DynamicError.__name__ = name
    _UNKNOWN_CLASSES[name] = DynamicError
    return DynamicError


def error_desc(entry: "tuple[int, str]") -> str:
    return entry[1]

errStringToClientError = {
    error_desc(ErrGRPCEmptyKey): ErrEmptyKey,
    error_desc(ErrGRPCKeyNotFound): ErrKeyNotFound,
    error_desc(ErrGRPCValueProvided): ErrValueProvided,
    error_desc(ErrGRPCLeaseProvided): ErrLeaseProvided,
    error_desc(ErrGRPCTooManyOps): ErrTooManyOps,
    error_desc(ErrGRPCDuplicateKey): ErrDuplicateKey,
    error_desc(ErrGRPCCompacted): ErrCompacted,
    error_desc(ErrGRPCFutureRev): ErrFutureRev,
    error_desc(ErrGRPCNoSpace): ErrNoSpace,
    error_desc(ErrGRPCLeaseNotFound): ErrLeaseNotFound,
    error_desc(ErrGRPCLeaseExist): ErrLeaseExist,
    error_desc(ErrGRPCLeaseTTLTooLarge): ErrLeaseTTLTooLarge,
    error_desc(ErrGRPCMemberExist): ErrMemberExist,
    error_desc(ErrGRPCPeerURLExist): ErrPeerURLExist,
    error_desc(ErrGRPCMemberNotEnoughStarted): ErrMemberNotEnoughStarted,
    error_desc(ErrGRPCMemberBadURLs): ErrMemberBadURLs,
    error_desc(ErrGRPCMemberNotFound): ErrMemberNotFound,
    error_desc(ErrGRPCRequestTooLarge): ErrRequestTooLarge,
    error_desc(ErrGRPCRequestTooManyRequests): ErrTooManyRequests,
    error_desc(ErrGRPCRootUserNotExist): ErrRootUserNotExist,
    error_desc(ErrGRPCRootRoleNotExist): ErrRootRoleNotExist,
    error_desc(ErrGRPCUserAlreadyExist): ErrUserAlreadyExist,
    error_desc(ErrGRPCUserEmpty): ErrUserEmpty,
    error_desc(ErrGRPCUserNotFound): ErrUserNotFound,
    error_desc(ErrGRPCRoleAlreadyExist): ErrRoleAlreadyExist,
    error_desc(ErrGRPCRoleNotFound): ErrRoleNotFound,
    error_desc(ErrGRPCAuthFailed): ErrAuthFailed,
    error_desc(ErrGRPCPermissionDenied): ErrPermissionDenied,
    error_desc(ErrGRPCRoleNotGranted): ErrRoleNotGranted,
    error_desc(ErrGRPCPermissionNotGranted): ErrPermissionNotGranted,
    error_desc(ErrGRPCAuthNotEnabled): ErrAuthNotEnabled,
    error_desc(ErrGRPCInvalidAuthToken): ErrInvalidAuthToken,
    error_desc(ErrGRPCInvalidAuthMgmt): ErrInvalidAuthMgmt,
    error_desc(ErrGRPCNoLeader): ErrNoLeader,
    error_desc(ErrGRPCNotLeader): ErrNotLeader,
    error_desc(ErrGRPCNotCapable): ErrNotCapable,
    error_desc(ErrGRPCStopped): ErrStopped,
    error_desc(ErrGRPCTimeout): ErrTimeout,
    error_desc(ErrGRPCTimeoutDueToLeaderFail): ErrTimeoutDueToLeaderFail,
    error_desc(ErrGRPCTimeoutDueToConnectionLost): ErrTimeoutDueToConnectionLost,
    error_desc(ErrGRPCUnhealthy): ErrUnhealthy,
    error_desc(ErrGRPCCorrupt): ErrCorrupt,
}
