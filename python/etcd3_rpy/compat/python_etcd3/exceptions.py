"""Exception classes of the python-etcd3 compatibility layer.

Every class keeps its python-etcd3 name, and every class that has a
native counterpart inherits that too, so an ``except`` clause written
for python-etcd3 and one written for :mod:`etcd3_rpy` catch the same
exception. Every class is also an :class:`etcd3_rpy.exceptions.EtcdError`.

The layer translates what the native client raises before the caller
sees it: :func:`translate_error` maps the native class onto the layer
class and chains the original as ``__cause__``; errors the layer has no
other name for — a refused request, a gone lease, a closed client — pass
through as the native class, carrying ``code`` and ``message`` where the
native ones have them.
"""

import functools
from collections.abc import Callable, Iterator
from typing import NoReturn, ParamSpec, TypeVar

from etcd3_rpy.exceptions import (
    EtcdAuthFailed,
    EtcdCompacted,
    EtcdError,
    EtcdRequestError,
    EtcdServerError,
    EtcdUnavailable,
    EtcdWatchInterrupted,
)

__all__ = [
    "ConnectionFailedError",
    "ConnectionTimeoutError",
    "Etcd3Exception",
    "InternalServerError",
    "PreconditionFailedError",
    "RevisionCompactedError",
    "WatchTimedOut",
    "translate_error",
]


class Etcd3Exception(EtcdError):
    """The base class of every python-etcd3 exception."""


class WatchTimedOut(Etcd3Exception):
    """A watch produced nothing within its timeout."""


class InternalServerError(Etcd3Exception, EtcdServerError):
    """etcd failed on its own side (the gRPC ``INTERNAL`` code)."""


class ConnectionFailedError(Etcd3Exception, EtcdUnavailable):
    """etcd is unreachable: the connection failed or the stream was cut.

    A cut watch stream carries the revision to resume from in
    ``resume_revision``.
    """

    resume_revision: int | None = None

    def __str__(self) -> str:
        return "etcd connection failed"


class ConnectionTimeoutError(Etcd3Exception, EtcdUnavailable):
    """The client's ``timeout`` elapsed before etcd answered."""

    def __str__(self) -> str:
        return "etcd connection timeout"


class PreconditionFailedError(Etcd3Exception, EtcdRequestError):
    """etcd refused the request with the ``FAILED_PRECONDITION`` code."""


class _PreconditionAuthFailed(PreconditionFailedError, EtcdAuthFailed):
    """A ``FAILED_PRECONDITION`` the native client classified as an
    authentication failure: both names stay catchable."""


class RevisionCompactedError(Etcd3Exception, EtcdCompacted):
    """The history is compacted below the revision the watch asked for.

    Attributes:
        compacted_revision: the minimum revision etcd still keeps — the
            python-etcd3 spelling of the native ``compact_revision``.
    """

    compacted_revision: int

    def __init__(self, compacted_revision: int) -> None:
        self.compacted_revision = compacted_revision
        EtcdCompacted.__init__(
            self,
            compacted_revision,
            "etcdserver: mvcc: required revision has been compacted",
        )


_LAYER_ERRORS = (
    ConnectionFailedError,
    ConnectionTimeoutError,
    InternalServerError,
    PreconditionFailedError,
    RevisionCompactedError,
    WatchTimedOut,
)


def translate_error(exc: BaseException) -> NoReturn:
    """Re-raise ``exc`` as the layer's exception, chaining it as the cause.

    A layer class that arrives here — an already translated error
    bubbling through a nested wrapper — passes through untouched.
    """
    if isinstance(exc, _LAYER_ERRORS):
        raise exc
    if isinstance(exc, EtcdCompacted):
        raise RevisionCompactedError(exc.compact_revision) from exc
    if isinstance(exc, EtcdWatchInterrupted):
        failed = ConnectionFailedError()
        failed.resume_revision = exc.resume_revision
        raise failed from exc
    if isinstance(exc, EtcdUnavailable):
        raise ConnectionFailedError() from exc
    if isinstance(exc, EtcdServerError) and exc.code == "INTERNAL":
        raise InternalServerError(exc.code, exc.message) from exc
    if isinstance(exc, EtcdAuthFailed) and exc.code == "FAILED_PRECONDITION":
        raise _PreconditionAuthFailed(exc.code, exc.message) from exc
    if isinstance(exc, EtcdRequestError) and exc.code == "FAILED_PRECONDITION":
        raise PreconditionFailedError(exc.code, exc.message) from exc
    raise exc


_P = ParamSpec("_P")
_T = TypeVar("_T")


def _handle_errors(fn: Callable[_P, _T]) -> Callable[_P, _T]:
    """Run a plain function, translating the native errors it raises."""

    @functools.wraps(fn)
    def handler(*args: _P.args, **kwargs: _P.kwargs) -> _T:
        try:
            return fn(*args, **kwargs)
        except EtcdError as exc:
            translate_error(exc)

    return handler


def _handle_errors_gen(fn: Callable[_P, Iterator[_T]]) -> Callable[_P, Iterator[_T]]:
    """Run a generator, translating the native errors raised while it runs."""

    @functools.wraps(fn)
    def handler(*args: _P.args, **kwargs: _P.kwargs) -> Iterator[_T]:
        try:
            yield from fn(*args, **kwargs)
        except EtcdError as exc:
            translate_error(exc)

    return handler
