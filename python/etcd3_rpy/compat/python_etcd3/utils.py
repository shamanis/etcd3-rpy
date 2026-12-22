"""Helpers of the python-etcd3 compatibility layer.

The names and the behaviour follow :mod:`etcd3.utils` of python-etcd3
0.12.0; the difference is in :func:`to_bytes`, which raises ``TypeError``
for a value that is neither ``str`` nor ``bytes`` where python-etcd3 let
an ``AttributeError`` escape from ``encode``.
"""

from collections.abc import Iterable, Iterator
from typing import TYPE_CHECKING, Any

if TYPE_CHECKING:
    from etcd3_rpy.compat.python_etcd3.events import Event
    from etcd3_rpy.compat.python_etcd3.watch import WatchResponse

__all__ = [
    "increment_last_byte",
    "lease_to_id",
    "response_to_event_iterator",
    "to_bytes",
]


def increment_last_byte(byte_string: bytes) -> bytes:
    """Return the key that sorts right after every key with this prefix.

    ``b"abc"`` becomes ``b"abd"``. Like python-etcd3, the last byte is
    incremented without a carry: a prefix ending on ``0xFF`` raises
    ``ValueError`` (the native :func:`etcd3_rpy.prefix_range_end` handles
    the carry, and the layer uses it nowhere that python-etcd3 did not).
    """
    s = bytearray(byte_string)
    s[-1] = s[-1] + 1
    return bytes(s)


def to_bytes(maybe_bytestring: str | bytes) -> bytes:
    """Encode a ``str`` to UTF-8, pass ``bytes`` through unchanged."""
    if isinstance(maybe_bytestring, bytes):
        return maybe_bytestring
    if isinstance(maybe_bytestring, str):
        return maybe_bytestring.encode("utf-8")
    raise TypeError(
        "keys and values must be str or bytes, not "
        f"{type(maybe_bytestring).__name__}"
    )


def lease_to_id(lease: Any) -> int:
    """The identifier of a lease, given the lease object or the number.

    An object with an ``id`` attribute answers with it; anything else is
    passed to ``int`` (a ``None`` becomes 0, "no lease").
    """
    lease_id = 0
    if hasattr(lease, "id"):
        lease_id = lease.id
    else:
        try:
            lease_id = int(lease)
        except TypeError:
            pass
    return lease_id


def response_to_event_iterator(
    response_iterator: Iterable["WatchResponse"],
) -> Iterator["Event"]:
    """Convert a watch response iterator to an event iterator."""
    for response in response_iterator:
        yield from response.events
