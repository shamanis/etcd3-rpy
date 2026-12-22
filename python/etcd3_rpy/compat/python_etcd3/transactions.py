"""Transaction comparisons and operations with the python-etcd3 syntax.

The comparisons build with comparison operators the way python-etcd3
does — ``etcd.transactions.value('/key') == 'doot'`` — and become the
native :class:`etcd3_rpy.Compare` objects when the transaction runs.

>>> from etcd3_rpy.compat.python_etcd3 import etcdrpc
>>> from etcd3_rpy.compat.python_etcd3.transactions import Value
>>> compare = Value("/doot/testing") == "doot"
>>> (compare.op == etcdrpc.Compare.EQUAL, compare.value)
(True, 'doot')
>>> type(compare.build_message()).__name__
'Compare'
>>> Value("/doot/testing").build_message()
Traceback (most recent call last):
    ...
ValueError: op must be one of =, !=, < or >
"""

from typing import Any, Literal

from etcd3_rpy._native import Compare as _NativeCompare

from . import etcdrpc
from .utils import to_bytes

__all__ = [
    "BaseCompare",
    "Create",
    "Delete",
    "Get",
    "Mod",
    "Put",
    "Txn",
    "Value",
    "Version",
]

_CompareOp = Literal["EQUAL", "NOT_EQUAL", "GREATER", "LESS"]

_OPERATORS: "dict[int | None, str | None]" = {
    etcdrpc.Compare.EQUAL: "==",
    etcdrpc.Compare.NOT_EQUAL: "!=",
    etcdrpc.Compare.LESS: "<",
    etcdrpc.Compare.GREATER: ">",
    None: None,
}

_OP_NAMES: "dict[int, _CompareOp]" = {
    etcdrpc.Compare.EQUAL: "EQUAL",
    etcdrpc.Compare.NOT_EQUAL: "NOT_EQUAL",
    etcdrpc.Compare.LESS: "LESS",
    etcdrpc.Compare.GREATER: "GREATER",
}


class BaseCompare:
    """One comparison of a transaction, built with an operator.

    The object holds its key and the compared value until the transaction
    runs; :meth:`build_message` turns it into the native comparison.

    ``<=`` and ``>=`` are not defined — python-etcd3 does not support
    them either, and using one raises ``TypeError``.
    """

    def __init__(
        self,
        key: str | bytes,
        range_end: str | bytes | None = None,
    ) -> None:
        self.key: str | bytes = key
        self.range_end: str | bytes | None = range_end
        self.value: Any = None
        self.op: int | None = None

    def __eq__(self, other: object) -> "BaseCompare":  # type: ignore[override]
        self.value = other
        self.op = etcdrpc.Compare.EQUAL
        return self

    def __ne__(self, other: object) -> "BaseCompare":  # type: ignore[override]
        self.value = other
        self.op = etcdrpc.Compare.NOT_EQUAL
        return self

    def __lt__(self, other: object) -> "BaseCompare":
        self.value = other
        self.op = etcdrpc.Compare.LESS
        return self

    def __gt__(self, other: object) -> "BaseCompare":
        self.value = other
        self.op = etcdrpc.Compare.GREATER
        return self

    def __repr__(self) -> str:
        if self.range_end is None:
            keys = str(self.key)
        else:
            keys = "[{}, {})".format(str(self.key), str(self.range_end))
        return "{}: {} {} '{}'".format(
            self.__class__, keys, _OPERATORS.get(self.op), str(self.value)
        )

    def build_message(self) -> _NativeCompare:
        """Build the native comparison for the transaction."""
        if self.op is None:
            raise ValueError("op must be one of =, !=, < or >")
        op_name = _OP_NAMES[self.op]
        range_end = (
            None if self.range_end is None else to_bytes(self.range_end)
        )
        return self._build_compare(to_bytes(self.key), op_name, range_end)

    def _build_compare(
        self, key: bytes, op: _CompareOp, range_end: bytes | None
    ) -> _NativeCompare:
        raise NotImplementedError


class Value(BaseCompare):
    """Compare the stored value of a key, byte by byte."""

    def _build_compare(
        self, key: bytes, op: _CompareOp, range_end: bytes | None
    ) -> _NativeCompare:
        return _NativeCompare.value(
            key, op, to_bytes(self.value), range_end=range_end
        )


class Version(BaseCompare):
    """Compare the version of the key; zero for a key that does not exist."""

    def _build_compare(
        self, key: bytes, op: _CompareOp, range_end: bytes | None
    ) -> _NativeCompare:
        return _NativeCompare.version(
            key, op, int(self.value), range_end=range_end
        )


class Create(BaseCompare):
    """Compare the revision that created the key; zero for a missing key."""

    def _build_compare(
        self, key: bytes, op: _CompareOp, range_end: bytes | None
    ) -> _NativeCompare:
        return _NativeCompare.create_revision(
            key, op, int(self.value), range_end=range_end
        )


class Mod(BaseCompare):
    """Compare the revision that last modified the key."""

    def _build_compare(
        self, key: bytes, op: _CompareOp, range_end: bytes | None
    ) -> _NativeCompare:
        return _NativeCompare.mod_revision(
            key, op, int(self.value), range_end=range_end
        )


class Put:
    """A put operation of a transaction branch."""

    def __init__(
        self,
        key: str | bytes,
        value: str | bytes,
        lease: Any = None,
        prev_kv: bool = False,
    ) -> None:
        self.key: str | bytes = key
        self.value: str | bytes = value
        self.lease: Any = lease
        self.prev_kv: bool = prev_kv


class Get:
    """A read operation of a transaction branch."""

    def __init__(
        self,
        key: str | bytes,
        range_end: str | bytes | None = None,
    ) -> None:
        self.key: str | bytes = key
        self.range_end: str | bytes | None = range_end


class Delete:
    """A delete operation of a transaction branch."""

    def __init__(
        self,
        key: str | bytes,
        range_end: str | bytes | None = None,
        prev_kv: bool = False,
    ) -> None:
        self.key: str | bytes = key
        self.range_end: str | bytes | None = range_end
        self.prev_kv: bool = prev_kv


class Txn:
    """A nested transaction: its own comparisons and branches."""

    def __init__(
        self,
        compare: list[BaseCompare],
        success: list[Any] | None = None,
        failure: list[Any] | None = None,
    ) -> None:
        self.compare: list[BaseCompare] = compare
        self.success: list[Any] | None = success
        self.failure: list[Any] | None = failure
