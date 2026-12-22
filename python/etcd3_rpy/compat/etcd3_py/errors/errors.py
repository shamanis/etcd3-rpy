"""The stream-level exception classes and ``get_client_error``.

Ported from etcd3-py (``etcd3/errors/errors.py``); no dependency on
``six`` — the bytes decoding is explicit.
"""

from .go_etcd_rpctypes_error import (
    Etcd3Exception,
    errStringToClientError,
    unknown_error_class,
)

__all__ = [
    "Etcd3StreamError",
    "Etcd3WatchCanceled",
    "UnsupportedServerVersion",
    "get_client_error",
]


class Etcd3StreamError(Etcd3Exception):
    """A stream read that failed before a response could be parsed."""

    def __init__(self, error: str, buf: bytes, resp: "object | None" = None) -> None:
        self.error = error
        self.buf = buf
        self.resp = resp
        super().__init__(error)


class Etcd3WatchCanceled(Etcd3Exception):
    """A watch canceled by the server, with its cancel response."""

    def __init__(self, error: str, resp: "object | None" = None) -> None:
        self.error = error
        self.resp = resp
        super().__init__(error)


class UnsupportedServerVersion(Etcd3Exception):
    """The server version check failed.

    Declared for compatibility; the layer never contacts ``/version``,
    so nothing raises it.
    """


def _native_class_for_unknown(code: "int | None") -> "type[Exception]":
    """The native class an unknown server error also inherits."""
    from etcd3_rpy import exceptions as native

    if code == 7:
        return native.EtcdAuthFailed
    if code == 14:
        return native.EtcdUnavailable
    if code == 15:
        return native.EtcdServerError
    return native.EtcdRequestError


def get_client_error(
    error: "str | bytes",
    code: "int | None" = None,
    status: "int | None" = None,
    response: "object | None" = None,
) -> Etcd3Exception:
    """The exception for one server error, as etcd3-py built them.

    The message text is looked up in the etcd error table; an unknown
    text becomes an ``ErrUnknownError`` whose class also inherits the
    native class of the answer.
    """
    if isinstance(error, (bytes, bytearray)):
        error = error.decode("utf-8", "replace")
    elif not isinstance(error, str):
        error = str(error)
    table = errStringToClientError
    if error in table:
        return table[error](error, code, status, response)
    cls = unknown_error_class(_native_class_for_unknown(code))
    return cls(error, code, status, response)
