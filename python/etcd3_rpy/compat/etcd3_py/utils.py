"""Small helpers ported from etcd3-py's ``etcd3/utils.py``.

No ``six`` and no socket introspection: the helpers the layer's own
code needs are kept; the host/identity helpers of upstream's ``Lock``
are replaced by plain constants there.
"""

import functools
import inspect
import logging
import time
from collections.abc import Callable
from typing import Any, TypeVar

__all__ = [
    "Etcd3Warning",
    "check_param",
    "incr_last_byte",
    "log",
    "retry",
]

T = TypeVar("T")

log = logging.getLogger("etcd3")


class Etcd3Warning(UserWarning):
    """A warning the layer emits for a conscious upstream difference."""


def incr_last_byte(origin: bytes) -> bytes:
    """The bytes just after ``origin``: the range end of a prefix scan.

    Raises ``ValueError`` when every byte is ``0xff`` — there is no key
    after ``b'\\xff' * n``.
    """
    modified = bytearray(origin)
    for i in range(len(modified) - 1, -1, -1):
        if modified[i] < 0xFF:
            modified[i] += 1
            return bytes(modified[: i + 1])
    raise ValueError("cannot increment the last byte of %r" % (origin,))


def check_param(at_least_one_of: "list[str] | None" = None, at_most_one_of: "list[str] | None" = None) -> "Callable[..., Any]":
    """Check that at least/at most one of the named params is given.

    A decorator, as upstream's: the check runs at call time and raises
    ``TypeError`` with upstream texts.
    """
    if not (at_least_one_of or at_most_one_of):
        raise TypeError("check_param() requires at least one argument of at_least_one_of, at_most_one_of")

    def deco(fn: "Callable[..., Any]") -> "Callable[..., Any]":
        @functools.wraps(fn)
        def inner(*args: Any, **kwargs: Any) -> Any:
            signature = inspect.signature(fn)
            bound = signature.bind_partial(*args, **kwargs)
            arguments = dict(bound.arguments)
            for name, value in list(arguments.items()):
                if name == "kwargs" and isinstance(value, dict):
                    arguments.pop(name)
                    arguments.update(value)
            if at_least_one_of and not [
                arguments.get(i) for i in at_least_one_of if arguments.get(i) is not None
            ]:
                raise TypeError(
                    "%s() requires at least one argument of %s" % (fn.__name__, ",".join(at_least_one_of))
                )
            if at_most_one_of and len(
                [arguments.get(i) for i in at_most_one_of if arguments.get(i) is not None]
            ) > 1:
                raise TypeError(
                    "%s() requires at most one of param %s" % (fn.__name__, " or ".join(at_most_one_of))
                )
            return fn(*args, **kwargs)

        return inner

    return deco


def retry(
    func: "Callable[[], T]",
    max_tries: int = 3,
    log: "logging.Logger | None" = None,
    err_cls: "type[Exception] | None" = None,
) -> T:
    """Call ``func`` until it succeeds, up to ``max_tries`` times.

    Upstream sleeps 0.3 s between attempts and logs every failure.
    """
    for attempt in range(max_tries):
        try:
            return func()
        except Exception as exc:  # noqa: BLE001 - the caller decides the fate
            if log is not None:
                log.warning(
                    "retry %s failed (%d/%d): %r",
                    getattr(func, "__name__", func),
                    attempt + 1,
                    max_tries,
                    exc,
                )
            if attempt + 1 >= max_tries:
                if err_cls is not None:
                    raise err_cls from exc
                raise
            time.sleep(0.3)
    raise AssertionError("unreachable")
