"""gRPC status codes, as the etcd gateway reports them.

Ported from etcd3-py (``etcd3/errors/go_grpc_codes.py``), which in turn
mirrors ``google.golang.org/grpc/codes`` and etcd's ``rpctypes``.
"""

__all__ = ["GRPCCode", "codeText"]


class GRPCCode:
    """The numeric gRPC status codes."""

    OK: int = 0
    Canceled: int = 1
    Unknown: int = 2
    InvalidArgument: int = 3
    DeadlineExceeded: int = 4
    NotFound: int = 5
    AlreadyExists: int = 6
    PermissionDenied: int = 7
    ResourceExhausted: int = 8
    FailedPrecondition: int = 9
    Aborted: int = 10
    OutOfRange: int = 11
    Unimplemented: int = 12
    Internal: int = 13
    Unavailable: int = 14
    DataLoss: int = 15
    Unauthenticated: int = 16


codeText: "dict[int, str]" = {
    0: "OK",
    1: "Canceled",
    2: "Unknown",
    3: "InvalidArgument",
    4: "DeadlineExceeded",
    5: "NotFound",
    6: "AlreadyExists",
    7: "PermissionDenied",
    8: "ResourceExhausted",
    9: "FailedPrecondition",
    10: "Aborted",
    11: "OutOfRange",
    12: "Unimplemented",
    13: "Internal",
    14: "Unavailable",
    15: "DataLoss",
    16: "Unauthenticated",
}
