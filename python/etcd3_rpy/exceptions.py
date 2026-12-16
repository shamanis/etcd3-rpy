"""Exception hierarchy of etcd3-rpy.

Every error the library raises derives from :class:`EtcdError`, so one
``except EtcdError`` catches anything the library can raise. The classes
are plain Python so they can use multiple inheritance (for example,
:class:`EtcdInvalidArgument` is also a ``ValueError``) and carry
documentation; the Rust side raises them by looking the classes up on the
installed package.

Categories, from the caller's point of view:

- :class:`EtcdUnavailable` — etcd is not reachable over the network;
  :class:`EtcdWatchInterrupted` is its watch subclass: the stream was cut
  and carries the revision to resume from;
- :class:`EtcdStatusError` subclasses — etcd answered, but refused or
  failed the request: :class:`EtcdAuthFailed` (credentials or permission),
  :class:`EtcdRequestError` (the request itself was rejected),
  :class:`EtcdServerError` (etcd failed on its side);
- :class:`EtcdInvalidArgument` — a bad argument was passed to the library;
  fix the call instead of retrying;
- :class:`EtcdRuntimeError` — the library's own state, not etcd: the
  process forked, the client is closed, an internal invariant failed;
- watch outcomes that need a decision:
  :class:`EtcdWatchInterrupted` (resume from ``resume_revision``),
  :class:`EtcdWatchCancelled` (etcd cancelled the watcher) and its
  subclass :class:`EtcdCompacted` (the history is compacted; re-read the
  state instead of resuming).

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
>>> from etcd3_rpy.exceptions import EtcdCompacted, EtcdWatchInterrupted
>>> interrupted = EtcdWatchInterrupted(41, "the watch stream was closed by etcd")
>>> interrupted.resume_revision
41
>>> isinstance(interrupted, EtcdUnavailable)
True
>>> compacted = EtcdCompacted(30, "etcdserver: mvcc: required revision has been compacted")
>>> compacted.compact_revision
30
>>> isinstance(compacted, EtcdWatchCancelled)
True
>>> from etcd3_rpy.exceptions import EtcdLeaseExpired
>>> expired = EtcdLeaseExpired("NOT_FOUND", "etcdserver: requested lease not found")
>>> expired.code, isinstance(expired, EtcdRequestError)
('NOT_FOUND', True)
"""

__all__ = [
    "EtcdAuthFailed",
    "EtcdCompacted",
    "EtcdError",
    "EtcdInvalidArgument",
    "EtcdLeaseExpired",
    "EtcdRequestError",
    "EtcdRuntimeError",
    "EtcdServerError",
    "EtcdStatusError",
    "EtcdUnavailable",
    "EtcdWatchCancelled",
    "EtcdWatchInterrupted",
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


class EtcdLeaseExpired(EtcdRequestError):
    """The lease is gone: it expired or was revoked, and etcd refused the
    request because of it.

    Raised when a ``put``, a transaction operation or a ``revoke`` names a
    lease etcd no longer knows (code ``NOT_FOUND``), and when a keep-alive
    stream or a ``refresh`` learns that the lease is gone. A holder of a
    lease stops on this one: the lock or registration it protected must be
    re-acquired, not retried. It is a subclass of :class:`EtcdRequestError`,
    so handlers of status errors still catch it, and ``code`` is always
    ``"NOT_FOUND"``.
    """


class EtcdServerError(EtcdStatusError):
    """etcd failed on its own side while handling the request.

    Covers internal etcd errors, data loss reports and deadlines that
    expired on the server.
    """


class EtcdWatchInterrupted(EtcdUnavailable):
    """The watch stream was cut by the network or closed by etcd.

    A break, not a library failure: everything through
    ``resume_revision`` is already received, and a fresh watch with
    ``start_revision=resume_revision`` delivers every change after it —
    the library never reconnects on its own.

    Attributes:
        resume_revision: the revision to start the next watch from.
        message: what cut the stream.
    """

    resume_revision: int
    message: str

    def __init__(self, resume_revision: int, message: str) -> None:
        self.resume_revision = resume_revision
        self.message = message
        super().__init__(f"{message} (resume from revision {resume_revision})")


class EtcdWatchCancelled(EtcdError):
    """etcd cancelled the watcher for a reason other than compaction.

    Attributes:
        reason: the reason text from etcd.
    """

    reason: str

    def __init__(self, reason: str) -> None:
        self.reason = reason
        super().__init__(reason)


class EtcdCompacted(EtcdWatchCancelled):
    """etcd cancelled the watcher because the history is compacted.

    Raised when the requested revision is already compacted or the
    watcher cannot keep up. Resuming with the same revision fails the
    same way: re-read the current state instead, and continue from the
    revision it returns.

    Attributes:
        compact_revision: the minimum revision etcd still keeps.
        reason: the reason text from etcd.
    """

    compact_revision: int
    reason: str

    def __init__(self, compact_revision: int, reason: str) -> None:
        self.compact_revision = compact_revision
        self.reason = reason
        super().__init__(
            f"etcd reported the minimum available revision {compact_revision}: {reason}"
        )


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
