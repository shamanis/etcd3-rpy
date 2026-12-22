"""The events of a watch, with the field names of python-etcd3.

Where python-etcd3 delegated every attribute through ``__getattr__``,
these events carry real properties: a migrating program reads the same
names, and the type checker sees them.
"""

from etcd3_rpy._native import Event as _NativeEvent
from etcd3_rpy._native import KeyValue as _KeyValue

__all__ = ["DeleteEvent", "Event", "PutEvent", "new_event"]


class Event:
    """One change of a watched key.

    The plain fields carry the state of the key after the change; the
    ``prev_*`` fields carry the state before it, with the zero values
    when the watch did not ask for the previous pairs.
    """

    def __init__(self, kv: _KeyValue, prev_kv: _KeyValue | None) -> None:
        self.key = kv.key
        self._kv = kv
        self._prev_kv = prev_kv

    @property
    def value(self) -> bytes:
        return self._kv.value

    @property
    def version(self) -> int:
        return self._kv.version

    @property
    def create_revision(self) -> int:
        return self._kv.create_revision

    @property
    def mod_revision(self) -> int:
        return self._kv.mod_revision

    @property
    def lease(self) -> int:
        return self._kv.lease

    @property
    def prev_key(self) -> bytes:
        return b"" if self._prev_kv is None else self._prev_kv.key

    @property
    def prev_value(self) -> bytes:
        return b"" if self._prev_kv is None else self._prev_kv.value

    @property
    def prev_version(self) -> int:
        return 0 if self._prev_kv is None else self._prev_kv.version

    @property
    def prev_create_revision(self) -> int:
        return 0 if self._prev_kv is None else self._prev_kv.create_revision

    @property
    def prev_mod_revision(self) -> int:
        return 0 if self._prev_kv is None else self._prev_kv.mod_revision

    @property
    def prev_lease(self) -> int:
        return 0 if self._prev_kv is None else self._prev_kv.lease

    def __str__(self) -> str:
        return "{type} key={key!r} value={value!r}".format(
            type=self.__class__, key=self.key, value=self.value
        )


class PutEvent(Event):
    """A key was written."""


class DeleteEvent(Event):
    """A key was deleted."""


def new_event(event: _NativeEvent) -> Event:
    """Wrap a native watch event in the python-etcd3 event class."""
    kv = event.kv
    if kv is None:
        raise ValueError(f"event without a key-value pair: {event.type}")
    if event.type == "PUT":
        return PutEvent(kv, event.prev_kv)
    if event.type == "DELETE":
        return DeleteEvent(kv, event.prev_kv)
    raise ValueError(f"Invalid op_name: {event.type}")
