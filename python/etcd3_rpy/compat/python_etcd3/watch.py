"""The watch plumbing of the compatibility layer.

The native watch stream delivers one event per ``next()``; python-etcd3
delivered responses, one per revision of etcd, with a header. This
module rebuilds the responses: consecutive events of one revision are
grouped into a :class:`WatchResponse`, and stream errors are translated
into the layer's exception classes.

Every running watch is served by a daemon feeder thread that pulls the
native stream into a queue; the consumer either reads grouped responses
from it (the iterator and one-shot forms, with a deadline) or receives
them through its callback on a second daemon thread (the callback
form).
"""

import logging
import queue
import threading
import time
from collections.abc import Callable, Iterator
from typing import Any, Literal

from etcd3_rpy._native import Event as _NativeEvent
from etcd3_rpy._native import WatchStream as _WatchStream
from etcd3_rpy.exceptions import EtcdError

from .events import Event, new_event
from .exceptions import WatchTimedOut, translate_error

__all__ = ["WatchResponse"]

_log = logging.getLogger(__name__)

# etcd sends the events of one revision together; a grouped response is
# finished once no same-revision event arrives within this window.
_GRACE = 0.02

_Item = "_NativeEvent | Exception | None"

_TakeKind = Literal["event", "error", "closed", "timeout"]

_EMPTY = object()  # the "nothing held" marker of the one-slot lookahead


class _WatchResponseHeader:
    """The header of a watch response: the revision of its events."""

    def __init__(self, revision: int) -> None:
        self.revision = revision


class WatchResponse:
    """One watch response: the header and the events of one revision."""

    def __init__(self, header: _WatchResponseHeader, events: list[Event]) -> None:
        self.header = header
        self.events = events


def _event_revision(event: _NativeEvent) -> int:
    kv = event.kv
    return 0 if kv is None else kv.mod_revision


class _WatchCore:
    """One running iterator watch: the native stream and its feeder.

    The feeder thread pulls the native stream into a queue; the consumer
    groups the events through :func:`_grouped`, optionally against a
    deadline (the one-shot form). :meth:`cancel` closes the stream,
    which wakes a waiting consumer, and is safe to repeat.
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


def _pull_queue(core: _WatchCore, deadline: float | None) -> Any:
    """The next event from a queued watch against a monotonic deadline.

    Raises ``WatchTimedOut`` when the deadline passes first.
    """
    remaining = None if deadline is None else deadline - time.monotonic()
    kind, item = core.take(remaining)
    if kind == "timeout":
        raise WatchTimedOut()
    return item


def _grouped(pull: "Callable[[float | None], Any]") -> "Iterator[WatchResponse]":
    """Group the items of one watch into responses, revision by revision.

    ``pull`` takes a monotonic deadline (``None`` — wait as long as it
    takes) and returns the next native event, a stream error, or ``None``
    at the end; it may raise (the one-shot deadline). The first item of a
    group waits without a deadline, the ones that may still belong to the
    same revision wait only for the grace window: etcd sends the events
    of one revision together. A stream error is translated into the
    layer's exception class; anything else propagates as it is.
    """
    held: list[Any] = [_EMPTY]  # one event of the next revision, held back

    def pull_held(deadline: float | None) -> Any:
        if held[0] is not _EMPTY:
            item = held[0]
            held[0] = _EMPTY
            return item
        return pull(deadline)

    while True:
        item = pull_held(None)
        if item is None:
            return
        if isinstance(item, Exception):
            if isinstance(item, EtcdError):
                translate_error(item)
            raise item
        revision = _event_revision(item)
        events = [new_event(item)]
        while True:
            try:
                following = pull_held(time.monotonic() + _GRACE)
            except WatchTimedOut:
                # The grace window closed: no more same-revision events.
                break
            if (
                isinstance(following, _NativeEvent)
                and _event_revision(following) == revision
            ):
                events.append(new_event(following))
                continue
            held[0] = following
            break
        yield WatchResponse(_WatchResponseHeader(revision), events)


class _CallbackWatch:
    """A registered callback watch: enough to cancel its stream once."""

    def __init__(self, stream: _WatchStream) -> None:
        self._stream = stream
        self._canceled = False

    def cancel(self) -> None:
        """Stop the watch; safe to call more than once."""
        if self._canceled:
            return
        self._canceled = True
        self._stream.close()


def _deliver(core: _WatchCore, callback: "Callable[[Any], None]") -> None:
    """Serve a callback watch: pull, group, deliver — on a daemon thread.

    A stream error is translated and delivered to the callback as an
    exception object, after which the watch ends. An exception raised by
    the callback itself is logged and does not stop the delivery.
    """
    try:
        for response in _grouped(lambda deadline: _pull_queue(core, deadline)):
            _safe_callback(callback, response)
    except EtcdError as exc:
        _safe_callback(callback, exc)


def _safe_callback(callback: "Callable[[Any], None]", argument: Any) -> None:
    try:
        callback(argument)
    except Exception:
        _log.exception("Watch callback failed")
