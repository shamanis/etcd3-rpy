"""Exception hierarchy of etcd3-rpy.

Every error the library raises derives from :class:`EtcdError`, so one
``except EtcdError`` catches anything the library can raise. The classes
are plain Python so they can use multiple inheritance (for example,
:class:`EtcdInvalidArgument` is also a ``ValueError``) and carry
documentation; the Rust side raises them by looking the classes up on the
installed package.

Categories, from the caller's point of view:

- :class:`EtcdUnavailable` — etcd is not reachable over the network;
- :class:`EtcdStatusError` subclasses — etcd answered, but refused or
  failed the request: :class:`EtcdAuthFailed` (credentials or permission),
  :class:`EtcdRequestError` (the request itself was rejected),
  :class:`EtcdServerError` (etcd failed on its side);
- :class:`EtcdInvalidArgument` — a bad argument was passed to the library;
  fix the call instead of retrying;
- :class:`EtcdRuntimeError` — the library's own state, not etcd: the
  process forked, the client is closed, an internal invariant failed.

Status errors expose the gRPC status as attributes: ``code`` is the gRPC
code name string (``"INVALID_ARGUMENT"``), ``message`` is the text from
etcd. Branch on ``code`` as a string, never on the exception text.

>>> from etcd3_rpy.exceptions import EtcdError, EtcdRequestError
>>> try:
...     raise EtcdRequestError("INVALID_ARGUMENT", "etcdserver: key not found")
... except EtcdError as exc:
...     print(exc.code, exc.message)
INVALID_ARGUMENT etcdserver: key not found
>>> issubclass(EtcdRequestError, EtcdError)
True
"""

__all__ = [
    "EtcdAuthFailed",
    "EtcdError",
    "EtcdInvalidArgument",
    "EtcdRequestError",
    "EtcdRuntimeError",
    "EtcdServerError",
    "EtcdStatusError",
    "EtcdUnavailable",
]


class EtcdError(Exception):
    """Base class for every exception this library raises."""


class EtcdUnavailable(EtcdError):
    """etcd is not reachable over the network.

    Raised when the connection cannot be established or the transport
    reports the server as unavailable, including a gRPC ``UNAVAILABLE``
    status.
    """


class EtcdStatusError(EtcdError):
    """A gRPC status with an error code came back from etcd.

    Attributes:
        code: the gRPC code name string, for example ``"INVALID_ARGUMENT"``.
        message: the status message text from etcd.
    """

    code: str
    message: str

    def __init__(self, code: str, message: str) -> None:
        self.code = code
        self.message = message
        super().__init__(f"[{code}] {message}")


class EtcdAuthFailed(EtcdStatusError):
    """etcd rejected the credentials or the caller lacks permission.

    Authentication errors are kept apart from network errors so a retry
    with new credentials is not mistaken for a connectivity problem.
    """


class EtcdRequestError(EtcdStatusError):
    """etcd refused the request itself.

    The request was well-formed but rejected — for example a wrong
    argument value inside a key range or a resource limit hit. Changing
    the request, not waiting, is the remedy.
    """


class EtcdServerError(EtcdStatusError):
    """etcd failed on its own side while handling the request.

    Covers internal etcd errors, data loss reports and deadlines that
    expired on the server.
    """


class EtcdInvalidArgument(EtcdError, ValueError):
    """A bad argument was passed to the library call.

    Raised before anything is sent to etcd — for example an empty key or
    an empty endpoint list. Also a ``ValueError``, so existing handlers
    for bad arguments catch it.
    """


class EtcdRuntimeError(EtcdError, RuntimeError):
    """The library cannot perform the operation in its current state.

    Raised, for example, when a client is used in a process created by
    ``fork`` after the client connected, or after the client was closed.
    """
