"""The synchronous call helpers of the etcd3-py layer.

``call`` runs one blocking native operation against a deadline: the
caller waits at most ``timeout`` seconds and gets
:class:`ConnectionTimeoutError` when the deadline passes first. The
operation itself keeps running — the layer cannot cancel it, and the
old client's ``timeout`` was a requests timeout, which bounded the
wait, not the operation.
"""

import threading
from collections.abc import Callable
from typing import Any
from typing import TypeVar

from .errors import ConnectionTimeoutError

__all__ = ["call"]

T = TypeVar("T")


def call(timeout: "float | None", fn: "Callable[[], T]", expired: "type[Exception]" = ConnectionTimeoutError) -> T:
    """Run ``fn`` and wait no longer than ``timeout`` seconds.

    Without ``timeout`` the call runs on the caller's thread. With one,
    it runs on a daemon thread; the deadline passing raises ``expired``
    while ``fn`` finishes in the background.
    """
    if timeout is None:
        return fn()

    outcome: "list[tuple[str, Any]]" = []

    def run() -> None:
        try:
            outcome.append(("ok", fn()))
        except BaseException as exc:  # noqa: BLE001 - reported to the waiter
            outcome.append(("error", exc))

    worker = threading.Thread(target=run, daemon=True)
    worker.start()
    worker.join(timeout)
    if worker.is_alive():
        raise expired()
    kind, value = outcome[0]
    if kind == "error":
        raise value
    return value  # type: ignore[no-any-return]
