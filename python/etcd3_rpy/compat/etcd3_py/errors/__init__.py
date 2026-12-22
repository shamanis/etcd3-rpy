"""The exceptions of the etcd3-py compatibility layer.

The ``Err*`` classes are etcd3-py's, with one addition: each also
inherits the native class of its gRPC code, so ``except
etcd3.errors.ErrCompacted`` and ``except EtcdRequestError`` catch the
same exception. Two network classes take the place of the transport
exceptions of requests and aiohttp: the layer raises them when etcd
cannot be reached at all.
"""

from .errors import (
    Etcd3StreamError,
    Etcd3WatchCanceled,
    UnsupportedServerVersion,
    get_client_error,
)
from .go_etcd_rpctypes_error import (
    Etcd3Exception,
    ErrAuthFailed,
    ErrAuthNotEnabled,
    ErrCompacted,
    ErrCorrupt,
    ErrDuplicateKey,
    ErrEmptyKey,
    ErrFutureRev,
    ErrInvalidAuthMgmt,
    ErrInvalidAuthToken,
    ErrKeyNotFound,
    ErrLeaseExist,
    ErrLeaseNotFound,
    ErrLeaseProvided,
    ErrLeaseTTLTooLarge,
    ErrMemberBadURLs,
    ErrMemberExist,
    ErrMemberNotEnoughStarted,
    ErrMemberNotFound,
    ErrNoLeader,
    ErrNoSpace,
    ErrNotCapable,
    ErrNotLeader,
    ErrPermissionDenied,
    ErrPermissionNotGranted,
    ErrPeerURLExist,
    ErrRequestTooLarge,
    ErrRoleAlreadyExist,
    ErrRoleNotFound,
    ErrRoleNotGranted,
    ErrRootRoleNotExist,
    ErrRootUserNotExist,
    ErrStopped,
    ErrTimeout,
    ErrTimeoutDueToConnectionLost,
    ErrTimeoutDueToLeaderFail,
    ErrTooManyOps,
    ErrTooManyRequests,
    ErrUnhealthy,
    ErrUserAlreadyExist,
    ErrUserEmpty,
    ErrUserNotFound,
    ErrValueProvided,
)
from etcd3_rpy.exceptions import EtcdError, EtcdUnavailable

__all__ = [
    "Etcd3Exception",
    "get_client_error",
    "Etcd3StreamError",
    "Etcd3WatchCanceled",
    "UnsupportedServerVersion",
    "ErrEmptyKey",
    "ErrKeyNotFound",
    "ErrValueProvided",
    "ErrLeaseProvided",
    "ErrTooManyOps",
    "ErrDuplicateKey",
    "ErrCompacted",
    "ErrFutureRev",
    "ErrNoSpace",
    "ErrLeaseNotFound",
    "ErrLeaseExist",
    "ErrLeaseTTLTooLarge",
    "ErrMemberExist",
    "ErrPeerURLExist",
    "ErrMemberNotEnoughStarted",
    "ErrMemberBadURLs",
    "ErrMemberNotFound",
    "ErrRequestTooLarge",
    "ErrTooManyRequests",
    "ErrRootUserNotExist",
    "ErrRootRoleNotExist",
    "ErrUserAlreadyExist",
    "ErrUserEmpty",
    "ErrUserNotFound",
    "ErrRoleAlreadyExist",
    "ErrRoleNotFound",
    "ErrAuthFailed",
    "ErrPermissionDenied",
    "ErrRoleNotGranted",
    "ErrPermissionNotGranted",
    "ErrAuthNotEnabled",
    "ErrInvalidAuthToken",
    "ErrInvalidAuthMgmt",
    "ErrNoLeader",
    "ErrNotLeader",
    "ErrNotCapable",
    "ErrStopped",
    "ErrTimeout",
    "ErrTimeoutDueToLeaderFail",
    "ErrTimeoutDueToConnectionLost",
    "ErrUnhealthy",
    "ErrCorrupt",
]


class ConnectionFailedError(Etcd3Exception, EtcdUnavailable):
    """etcd cannot be reached: the connection was refused or cut."""

    def __init__(self, message: "str | None" = None) -> None:
        # Exception.__init__: the native base takes no attributes here.
        Exception.__init__(self, message or "etcd connection failed")


class ConnectionTimeoutError(Etcd3Exception, EtcdUnavailable):
    """The client ``timeout`` passed while the operation was running.

    The operation itself is not canceled; it finishes in the background.
    """

    def __init__(self, message: "str | None" = None) -> None:
        Exception.__init__(self, message or "etcd connection timeout")
