"""The watch API: the gateway-shaped stream of watch responses.

The native stream delivers one event per read and no creation
confirmation; the old client read :class:`models.etcdserverpbWatchResponse`
objects — a confirmation first, then one response per revision of
etcd. This module rebuilds them over the shared feeder
(:class:`etcd3_rpy.compat._stream._WatchCore`): a cancellation from
compaction becomes a cancel response followed by a connection cut, a
read timeout raises ``ConnectionTimeoutError`` and leaves the stream
alive.
"""

import time
from typing import Any, Iterator

from etcd3_rpy.exceptions import EtcdCompacted, EtcdError

from .._convert import decode_event, encode_key
from ..._stream import _WatchCore
from ..errors import ConnectionFailedError, ConnectionTimeoutError
from ..models import etcdserverpbWatchResponse, mvccpbEvent
from ..utils import incr_last_byte
from .base import BaseAPI

__all__ = ["WatchAPI", "ModelizedWatchStream"]

# etcd sends the events of one revision together; a response is
# finished once no same-revision event arrives within this window.
_GRACE = 0.02

_EMPTY = object()


def _remaining(deadline: "float | None") -> "float | None":
    if deadline is None:
        return None
    return max(deadline - time.monotonic(), 0.0)


def _event_revision(event: Any) -> int:
    kv = event.kv
    return 0 if kv is None else kv.mod_revision


def _event_model(event: Any) -> mvccpbEvent:
    return mvccpbEvent(**decode_event(event))


class ModelizedWatchStream:
    """The gateway-shaped watch stream: iterate it for responses."""

    def __init__(
        self, core: _WatchCore, header: "dict[str, Any]", timeout: "float | None", translator: Any = None
    ) -> None:
        self._core = core
        self._header = header
        self._timeout = timeout
        self._translator = translator
        self._responses: "Iterator[Any] | None" = None
        self._stopped = False
        self._created_sent = False
        self._serial = 0
        core.start(self._feeder_name())

    def __iter__(self) -> "ModelizedWatchStream":
        return self

    def __next__(self) -> Any:
        if self._stopped:
            raise StopIteration
        if self._responses is None:
            self._responses = self._read()
        try:
            return next(self._responses)
        except ConnectionTimeoutError:
            # the read timed out; the stream stays alive and the next
            # read continues it
            self._responses = None
            raise
        except StopIteration:
            self._stopped = True
            raise

    def _read(self) -> "Iterator[Any]":
        """The responses: the created mark, then revision groups."""
        core = self._core
        # The created mark: the gateway confirmed the watch first; a
        # new reader after a timed-out read must not repeat it.
        if not self._created_sent:
            self._created_sent = True
            yield etcdserverpbWatchResponse(header=dict(self._header), created=True)
        held: "list[Any]" = [_EMPTY]
        while True:
            item = held[0]
            if item is not _EMPTY:
                held[0] = _EMPTY
                if isinstance(item, tuple):  # a deferred stream error
                    self._raise_stream_error(item[1])
            else:
                deadline = None if self._timeout is None else time.monotonic() + self._timeout
                kind, item = core.take(_remaining(deadline))
                if kind == "timeout":
                    # The stream stays alive; the next read continues it.
                    raise ConnectionTimeoutError()
                if kind == "closed":
                    return
                if kind == "error":
                    if isinstance(item, EtcdCompacted):
                        self._core.cancel()
                        yield self._cancel_response(item)
                        raise ConnectionFailedError() from item
                    self._raise_stream_error(item)
                    return  # pragma: no cover - always raises
            revision = _event_revision(item)
            events = [_event_model(item)]
            while True:
                try:
                    kind, following = core.take(_remaining(time.monotonic() + _GRACE))
                except ConnectionTimeoutError:
                    break  # the grace window closed: the group is done
                if kind == "timeout":
                    break
                if kind == "closed":
                    held[0] = None
                    break
                if kind == "error":
                    held[0] = ("error", following)
                    break
                if _event_revision(following) == revision:
                    events.append(_event_model(following))
                    continue
                held[0] = following
                break
            yield self._watch_response(revision, events)
            if held[0] is None:
                return

    def _cancel_response(self, item: EtcdCompacted) -> Any:
        """The cancel response the gateway sent on a compacted watch."""
        return etcdserverpbWatchResponse(
            header=dict(self._header),
            canceled=True,
            compact_revision=item.compact_revision,
            cancel_reason=item.reason,
        )

    def _watch_response(self, revision: int, events: "list[Any]") -> Any:
        header = dict(self._header)
        header["revision"] = revision
        return etcdserverpbWatchResponse(events=events, header=header)

    def _raise_stream_error(self, item: Exception) -> None:
        """Raise the layer's failure for one native stream error."""
        if isinstance(item, EtcdError) and self._translator is not None:
            self._translator(item)  # raises the layer's exception
        raise ConnectionFailedError() from item

    def _feeder_name(self) -> str:
        ModelizedWatchStream._counter += 1
        return "etcd3_py-watch-%d" % ModelizedWatchStream._counter

    _counter = 0

    def close(self) -> None:
        """Stop the watch; safe to call more than once."""
        self._stopped = True
        self._core.cancel()

    def __enter__(self) -> "ModelizedWatchStream":
        return self

    def __exit__(self, exc_type: Any, exc_val: Any, exc_tb: Any) -> None:
        self.close()


class WatchAPI(BaseAPI):
    """The watch operations of the old gateway."""

    def watch_create(
        self,
        key: Any = None,
        range_end: Any = None,
        start_revision: "int | None" = None,
        progress_notify: Any = None,
        prev_kv: Any = None,
        prefix: bool = False,
        all: bool = False,
        no_put: bool = False,
        no_delete: bool = False,
        **kwargs: Any,
    ) -> Any:
        """WatchCreate creates a watch stream on a key or key range.

        ``progress_notify`` is accepted; the bridge sends no progress
        notifications. ``timeout`` in ``kwargs`` bounds each read.
        """
        arguments, timeout = _watch_arguments(
            key,
            range_end=range_end,
            start_revision=start_revision,
            progress_notify=progress_notify,
            prev_kv=prev_kv,
            prefix=prefix,
            all=all,
            no_put=no_put,
            no_delete=no_delete,
            extra=kwargs,
        )
        header = self._refresh_header()
        stream = self._run(lambda nc: nc.watch.watch(**arguments))
        per_call = timeout if timeout is not None else getattr(self, "timeout", None)
        return ModelizedWatchStream(
            _WatchCore(stream), header, per_call, translator=getattr(self, "_translate", None)
        )


def _watch_arguments(
    key: Any,
    range_end: Any = None,
    start_revision: "int | None" = None,
    progress_notify: Any = None,
    prev_kv: Any = None,
    prefix: bool = False,
    all: bool = False,
    no_put: bool = False,
    no_delete: bool = False,
    extra: "dict[str, Any] | None" = None,
) -> "tuple[dict[str, Any], float | None]":
    """The native watch call arguments from the old API's ones.

    Returns the keyword arguments and the per-read timeout the caller
    asked for (``timeout`` in ``extra``).
    """
    if all:
        key = range_end = "\0"
    if prefix:
        range_end = incr_last_byte(encode_key(key))
    extra = dict(extra or {})
    extra.pop("fragment", None)
    timeout = extra.pop("timeout", None)
    if extra:
        raise TypeError("unexpected watch arguments: %s" % ", ".join(sorted(extra)))
    arguments = {
        "key": encode_key(key),
        "range_end": encode_key(range_end) if range_end is not None else None,
        "start_revision": start_revision,
        "prev_kv": bool(prev_kv),
        "no_put": bool(no_put),
        "no_delete": bool(no_delete),
    }
    return arguments, timeout
