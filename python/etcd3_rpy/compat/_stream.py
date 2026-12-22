"""The shared watch plumbing of the compatibility layers.

The native watch stream delivers one event per ``next()``; both old
clients delivered responses — python-etcd3 one per revision of etcd
with a header, etcd3-py the same per revision with ``created`` and
``canceled`` marks. The queue and the feeder thread are common; the
response shapes and the error translation belong to each layer.

Every running watch is served by a daemon feeder thread that pulls the
native stream into a :class:`_WatchCore`; the consumer either reads
grouped responses from it (the iterator and one-shot forms, with a
deadline) or receives them through its callback on a second daemon
thread (the callback form).
"""

import queue
import threading
import time
from typing import Any, Literal

from etcd3_rpy._native import WatchStream as _WatchStream

__all__ = ["_WatchCore"]

_Item = "_NativeEvent | Exception | None"

_TakeKind = Literal["event", "error", "closed", "timeout"]


class _WatchCore:
    """One running watch: the native stream and its feeder.

    The feeder thread pulls the native stream into a queue; the
    consumer reads it through :meth:`take` (with a timeout) or
    :meth:`items` (an iterator against a deadline). :meth:`cancel`
    closes the stream, which wakes a waiting consumer, and is safe to
    repeat.
    """

    def __init__(self, stream: _WatchStream) -> None:
        self._stream = stream
        self._queue: "queue.Queue[Any]" = queue.Queue()
        self._canceled = False

    def start(self, name: str) -> None:
        threading.Thread(name=name, target=self._feed, daemon=True).start()

    def cancel(self) -> None:
        """Stop the watch; safe to call more than once."""
        if self._canceled:
            return
        self._canceled = True
        self._stream.close()

    def take(self, timeout: float | None) -> tuple[_TakeKind, Any]:
        """The next queue item: an event, an error, the end, or a timeout."""
        if timeout is None:
            item = self._queue.get()
        else:
            try:
                item = self._queue.get(timeout=max(timeout, 0.0))
            except queue.Empty:
                return "timeout", None
        if item is None:
            return "closed", None
        if isinstance(item, Exception):
            return "error", item
        return "event", item

    def _feed(self) -> None:
        try:
            for event in self._stream:
                self._queue.put(event)
        except Exception as exc:
            self._queue.put(exc)
        self._queue.put(None)
