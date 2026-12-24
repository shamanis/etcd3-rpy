"""The ``Watcher`` utility: callbacks, filters and reconnection.

Ported from etcd3-py's ``etcd3/stateful/watch.py`` plus master's
``unEvent``. One conscious difference: a stream creation failure after
the first attempt counts as a connection failure and spends an
attempt, so the watcher survives etcd being down for up to
``max_retries`` reconnects (``-1`` — unlimited). The very first
creation still fails at once, like upstream's.
"""

import logging
import re
import threading
import time
from collections import deque
from typing import Any

from ..errors import ConnectionFailedError, ConnectionTimeoutError
from ..errors.errors import Etcd3WatchCanceled
from ..models import EventEventType
from ..utils import check_param, log
from .transaction import Txn  # noqa: F401 - re-exported for typing users

__all__ = ["OnceTimeout", "KeyValue", "Event", "Watcher", "EventType"]

EventType = EventEventType


class OnceTimeout(IOError):
    """A watch_once whose timeout passed."""


class KeyValue(object):
    """The key-value of an event."""

    def __init__(self, data: Any) -> None:
        self._model = data
        self.key = data.key
        self.create_revision = data.create_revision
        self.mod_revision = data.mod_revision
        self.value = data.value
        self.lease = data.lease

    def get(self, key: str, default: Any = None) -> Any:
        return self._model.get(key, default)

    def __getitem__(self, item: str) -> Any:
        return self._model.get(item)

    def __iter__(self) -> Any:
        return iter(self._model)

    def __contains__(self, item: object) -> bool:
        return item in self._model

    def __repr__(self) -> str:
        return "<KeyValue of '%s'>" % self.key


class Event(KeyValue):
    """A watch event."""

    def __init__(self, data: Any, header: Any = None) -> None:
        super().__init__(data.kv)
        self.header = header
        # PUT is the enum's zero value: the gateway omitted it, and the
        # old decode read the field as the empty string.
        self.type = data.type or EventType.PUT
        self.prev_kv: "KeyValue | None" = None
        if "prev_kv" in data:
            self.prev_kv = KeyValue(data.prev_kv)

    def __repr__(self) -> str:
        return "<WatchEvent %s '%s'>" % (self.type.value, self.key)


class Watcher(object):
    """Watch events and dispatch them to the callbacks."""

    @check_param(at_least_one_of=["key", "all"], at_most_one_of=["range_end", "prefix", "all"])
    def __init__(
        self,
        client: Any,
        max_retries: int = -1,
        key: Any = None,
        range_end: Any = None,
        start_revision: "int | None" = None,
        progress_notify: Any = None,
        prev_kv: Any = None,
        prefix: Any = None,
        all: Any = None,
        no_put: bool = False,
        no_delete: bool = False,
        timeout: "float | None" = None,
    ) -> None:
        self.client = client
        self.revision: "int | None" = None
        self.watch_id: "int | None" = None
        self.retries = 0
        self.errors: "deque[Any]" = deque(maxlen=20)
        if max_retries == -1:
            max_retries = 9223372036854775807  # maxint
        self.max_retries = max_retries
        self.callbacks: "list[Any]" = []
        self.watching = False
        self.timeout = timeout  # the default timeout of the watch reads
        self._thread: "threading.Thread | None" = None
        self._resp: Any = None
        self._once = False
        self.key = key
        self.range_end = range_end
        self.start_revision: "int | None" = start_revision
        self.progress_notify = progress_notify
        self.prev_kv = prev_kv
        self.prefix = prefix
        self.all = all
        self.no_put = no_put
        self.no_delete = no_delete

    def set_default_timeout(self, timeout: "float | None") -> None:
        """Set the default timeout of the watch reads."""
        self.timeout = timeout

    def clear_revision(self) -> None:
        """Clear the start_revision stored in the watcher."""
        self.start_revision = None
        self.revision = None

    def clear_callbacks(self) -> None:
        """Remove all callbacks."""
        self.callbacks = []

    def request_create(self) -> Any:
        """Start a watch request, from the last revision on a retry."""
        if self.revision is not None:  # continue the last watch
            self.start_revision = self.revision + 1
        return self.client.watch_create(
            key=self.key,
            range_end=self.range_end,
            start_revision=self.start_revision,
            progress_notify=self.progress_notify,
            prev_kv=self.prev_kv,
            prefix=self.prefix,
            all=self.all,
            no_put=self.no_put,
            no_delete=self.no_delete,
            timeout=self.timeout,
        )

    @staticmethod
    def get_filter(filter: Any) -> Any:
        """The event filter function for one ``onEvent`` filter."""
        if callable(filter):
            filter_func: Any = filter
        elif isinstance(filter, (str, bytes, bytearray)):
            pattern = filter.decode("utf-8") if isinstance(filter, (bytes, bytearray)) else filter
            regex = re.compile(pattern)

            def filter_func(e: Any) -> Any:
                key = e.key
                try:
                    key = key.decode("utf-8") if isinstance(key, (bytes, bytearray)) else key
                except Exception:  # noqa: BLE001 - not text, no match
                    return None
                return regex.match(key)

        elif filter is None:
            filter_func = lambda e: True  # noqa: E731
        elif isinstance(filter, EventType):
            filter_func = lambda e: e.type == filter  # noqa: E731
        else:
            raise TypeError("expect filter to be one of string, EventType, callable got %s" % type(filter))
        return filter_func

    def onEvent(self, filter_or_cb: Any, cb: Any = None) -> None:
        """Add a callback for the events matching the filter."""
        if cb:
            filter = filter_or_cb
        else:
            filter = None
            cb = filter_or_cb
        if not callable(cb):
            raise TypeError("callback should be a callable")
        self.callbacks.append((self.get_filter(filter), filter, cb))

    def unEvent(self, filter: Any = None, cb: Any = None) -> None:
        """Remove the callbacks matching the filter or the callback."""
        if filter is None and cb is None:
            self.callbacks = []
            return
        remaining = []
        for item_filter, item_filter_orig, item_cb in self.callbacks:
            drop = (cb is not None and item_cb == cb) or (
                filter is not None and item_filter_orig is not None and _same_filter(item_filter_orig, filter)
            )
            if not drop:
                remaining.append((item_filter, item_filter_orig, item_cb))
        self.callbacks = remaining

    def dispatch_event(self, event: Any) -> None:
        """Call the callbacks whose filter fits this event."""
        for filter, _, cb in self.callbacks:
            if filter(event):
                cb(event)

    def _ensure_callbacks(self) -> None:
        if not self.callbacks:
            raise TypeError("haven't watch on any event yet, use onEvent to watch a event")

    def _ensure_not_watching(self) -> None:
        if self.watching is True:
            raise RuntimeError("already watching")
        if self._thread and self._thread.is_alive() and self._thread.ident != threading.get_ident():
            raise RuntimeError("watch thread seems running")

    def _kill_response_stream(self) -> None:
        if self._resp is not None:
            try:
                self._resp.close()
            except Exception:  # noqa: BLE001 - already closed
                pass
            self._resp = None

    def run(self) -> None:
        """Watch and dispatch the events to the callbacks, here."""
        self._ensure_callbacks()
        self._ensure_not_watching()
        self.errors.clear()
        try:
            with self:
                for event in self:
                    self.dispatch_event(event)
        finally:
            self._kill_response_stream()
            self.watching = False

    #: How long `stop()` waits for the watcher thread to come back. The
    #: core bounds every watch creation, so a thread wedged in a creation
    #: the server never answers ends within that deadline; the join waits
    #: a little longer before giving up on the thread.
    STOP_JOIN_TIMEOUT = 35.0

    def stop(self) -> None:
        """Stop watching; safe to call more than once. Waits for the
        watcher thread for a bounded time: the thread may be inside a
        watch creation that the server never answers, and the core
        deadline ends that within ``STOP_JOIN_TIMEOUT``. Past the bound
        the thread is detached with a warning instead of blocking the
        caller forever (a daemon thread dies with the process)."""
        log.debug("stop watching")
        self.watching = False
        self._kill_response_stream()
        if self._thread and self._thread.is_alive() and self._thread.ident != threading.get_ident():
            self._thread.join(timeout=self.STOP_JOIN_TIMEOUT)
            if self._thread.is_alive():
                log.warning(
                    "the watcher thread did not stop within %ss; detaching it",
                    self.STOP_JOIN_TIMEOUT,
                )

    cancel = stop

    def runDaemon(self) -> None:
        """Watch in a daemon thread."""
        self._ensure_callbacks()
        self._ensure_not_watching()
        t = self._thread = threading.Thread(target=self.run)
        t.daemon = True
        t.start()

    def watch_once(self, filter: Any = None, timeout: "float | None" = None) -> Any:
        """The first event matching the filter, or ``None`` on timeout."""
        filter_func = self.get_filter(filter)
        old_timeout = self.timeout
        self.timeout = timeout
        try:
            self._once = True
            with self:
                for event in self:
                    if filter_func(event):
                        return event
        except OnceTimeout:
            return None
        finally:
            self.stop()
            self._once = False
            self.timeout = old_timeout

    def __enter__(self) -> "Watcher":
        self._ensure_not_watching()
        self._resp = self.request_create()
        return self

    def __exit__(self, exc_type: Any, exc_val: Any, exc_tb: Any) -> None:
        self.stop()

    def __del__(self) -> None:
        try:
            self.stop()
        except Exception:  # noqa: BLE001 - at interpreter shutdown
            pass

    def __iter__(self) -> Any:
        self.errors.clear()
        retries = 0
        while True:
            if self._resp is None:
                try:
                    self._resp = self.request_create()
                except ConnectionFailedError as exc:
                    if retries == 0 or retries >= self.max_retries:
                        raise
                    self.errors.append(exc)
                    log.debug("failed creating the watch (times:%d), retrying %s", retries, exc)
                    retries += 1
                    time.sleep(0.2)
                    continue
            try:
                self.watching = True
                with self._resp:
                    for response in self._resp:
                        self.revision = response.header.revision
                        if response.get("created", False):
                            self.watch_id = response.watch_id
                            if self.start_revision is None:
                                self.start_revision = response.header.revision
                        if "events" in response:
                            for model in response.events:
                                yield Event(model, response.header)
                            continue
                        canceled = response.get("canceled", False) or response.get("compact_revision", 0)
                        if canceled:
                            compacted = bool(response.get("compact_revision", 0))
                            if compacted:
                                err: Any = Etcd3WatchCanceled(
                                    "watch on compacted revision: %d" % (self.start_revision or 0), response
                                )
                            else:
                                err = Etcd3WatchCanceled(response.cancel_reason, response)
                            if retries == 0 or retries >= self.max_retries:
                                raise err
                            self.errors.append(err)
                            log.debug("failed watching (times:%d), retrying %s", retries, err)
                            if compacted:
                                self.revision = response.compact_revision - 1
                            self._kill_response_stream()  # the next read is the cut
            except ConnectionTimeoutError as exc:
                if self._once:
                    raise OnceTimeout() from exc
                self._resp = None
                if retries < self.max_retries:
                    self.errors.append(exc)
                    log.debug("watch read timed out (times:%d), retrying %s", retries, exc)
                    retries += 1
                else:
                    self.stop()
                    raise
            except ConnectionFailedError as exc:
                if not self.watching:
                    return  # stopped by the user
                self._resp = None
                if retries < self.max_retries:
                    self.errors.append(exc)
                    log.debug("failed watching (times:%d), retrying %s", retries, exc)
                    retries += 1
                else:
                    self.stop()
                    raise
            if not self.watching:
                return  # the stream ended because stop() was called
            time.sleep(0.2)


def _same_filter(a: Any, b: Any) -> bool:
    if isinstance(a, (str, bytes, bytearray)) and isinstance(b, (str, bytes, bytearray)):
        return a == b
    return a is b
