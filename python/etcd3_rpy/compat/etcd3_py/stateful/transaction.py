"""The ``Txn`` utility: comparisons with operators, ops as dicts.

Ported from etcd3-py's ``etcd3/stateful/transaction.py`` plus master's
``clone()``: a human-friendly builder over :meth:`KVAPI.txn`.
"""

import copy
from typing import Any

from ..apis.kv import KVAPI
from ..models import CompareCompareResult, CompareCompareTarget, RangeRequestSortOrder, RangeRequestSortTarget
from ..utils import check_param, incr_last_byte

__all__ = ["Txn", "TxnCompareOp"]

kv = KVAPI()


def _enum_value(value: Any) -> Any:
    from enum import Enum

    return value.value if isinstance(value, Enum) else value


class Txn(object):
    """The transaction builder the client's ``Txn()`` factory returns."""

    def __init__(self, client: Any, compare: Any = None, success: Any = None, failure: Any = None) -> None:
        self.client = client
        self._compare: "list[Any]" = list(compare or [])
        self._success: "list[Any]" = list(success or [])
        self._failure: "list[Any]" = list(failure or [])

    def clear(self) -> None:
        """Clear all ops."""
        self._compare = []
        self._success = []
        self._failure = []

    def compare(self, compareOp: Any) -> "Txn":
        """Add a test to the transaction guard component."""
        if isinstance(compareOp, TxnCompareOp):
            compareOp = compareOp.to_compare()
        self._compare.append(compareOp)
        return self

    If = compare

    def success(self, successOp: Any) -> "Txn":
        """Add a database operation to the success component."""
        self._success.append(successOp)
        return self

    Then = success

    def failure(self, failureOp: Any) -> "Txn":
        """Add a database operation to the failure component."""
        self._failure.append(failureOp)
        return self

    Else = failure

    def commit(self) -> Any:
        """Commit the transaction through the client."""
        return self.client.txn(compare=self._compare, success=self._success, failure=self._failure)

    def clone(self) -> "Txn":
        """An independent copy: the lists do not share their items."""
        return Txn(
            self.client,
            compare=copy.deepcopy(self._compare),
            success=copy.deepcopy(self._success),
            failure=copy.deepcopy(self._failure),
        )

    def __copy__(self) -> "Txn":
        return self.clone()

    @staticmethod
    @check_param(at_least_one_of=["key", "all"], at_most_one_of=["range_end", "prefix", "all"])
    def key(key: Any = None, range_end: Any = None, prefix: Any = None, all: Any = None) -> "TxnCompareOp":
        """The compare target of a key."""
        if all:
            key = range_end = "\0"
        if prefix:
            range_end = incr_last_byte(_as_bytes(key))
        return TxnCompareOp(key, range_end=range_end)

    @staticmethod
    def range(
        key: Any = None,
        range_end: Any = None,
        limit: int = 0,
        revision: "int | None" = None,
        serializable: bool = False,
        keys_only: bool = False,
        count_only: bool = False,
        min_mod_revision: "int | None" = None,
        max_mod_revision: "int | None" = None,
        min_create_revision: "int | None" = None,
        max_create_revision: "int | None" = None,
        sort_order: Any = RangeRequestSortOrder.NONE,
        sort_target: Any = RangeRequestSortTarget.KEY,
        prefix: Any = None,
        all: Any = None,
    ) -> Any:
        """A range operation of the transaction."""
        return kv.range(
            key=key,
            range_end=range_end,
            limit=limit,
            revision=revision,
            serializable=serializable,
            keys_only=keys_only,
            count_only=count_only,
            min_mod_revision=min_mod_revision,
            max_mod_revision=max_mod_revision,
            min_create_revision=min_create_revision,
            max_create_revision=max_create_revision,
            sort_order=sort_order,
            sort_target=sort_target,
            prefix=prefix,
            all=all,
            txn_obj=True,
        )

    @staticmethod
    def put(key: Any, value: Any, lease: int = 0, prev_kv: bool = False, ignore_value: bool = False, ignore_lease: bool = False) -> Any:
        """A put operation of the transaction."""
        return kv.put(
            key=key,
            value=value,
            lease=lease,
            prev_kv=prev_kv,
            ignore_value=ignore_value,
            ignore_lease=ignore_lease,
            txn_obj=True,
        )

    @staticmethod
    def delete(key: Any = None, range_end: Any = None, prev_kv: bool = False, prefix: Any = None, all: Any = None) -> Any:
        """A delete operation of the transaction."""
        return kv.delete_range(key=key, range_end=range_end, prev_kv=prev_kv, prefix=prefix, all=all, txn_obj=True)


def _as_bytes(value: Any) -> bytes:
    from .._convert import encode_key

    return encode_key(value)


class TxnCompareOp(object):
    """The comparison of one key, built with the operators."""

    def __init__(self, key: Any, range_end: Any = None) -> None:
        if not isinstance(key, (str, bytes, bytearray)):
            raise TypeError("parameter 'key' expects (str, bytes) got '%s'" % type(key))
        self._key = key
        self._range_end = range_end
        self._result: Any = None
        self._target: Any = None
        self._tmp_target: Any = None
        self._version: Any = None
        self._create_revision: Any = None
        self._mod_revision: Any = None
        self._lease: Any = None
        self._value: Any = None

    def _check_target(self) -> None:
        if self._target:
            raise TypeError("already set a target '%s'" % _enum_value(self._target))

    @property
    def value(self) -> "TxnCompareOp":
        """The value of the key."""
        self._check_target()
        self._tmp_target = CompareCompareTarget.VALUE
        return self

    @property
    def mod(self) -> "TxnCompareOp":
        """The mod_revision of the key."""
        self._check_target()
        self._tmp_target = CompareCompareTarget.MOD
        return self

    @property
    def version(self) -> "TxnCompareOp":
        """The version of the key."""
        self._check_target()
        self._tmp_target = CompareCompareTarget.VERSION
        return self

    @property
    def create(self) -> "TxnCompareOp":
        """The create_revision of the key."""
        self._check_target()
        self._tmp_target = CompareCompareTarget.CREATE
        return self

    @property
    def lease(self) -> "TxnCompareOp":
        """The lease of the key."""
        self._check_target()
        self._tmp_target = CompareCompareTarget.LEASE
        return self

    def _set_target(self, other: Any) -> None:
        self._target = self._tmp_target
        if not self._target:
            raise TypeError(
                "should specify a target (version, create, mod, value) to compare, "
                "e.g. txn.key('foo').value == 'bar'"
            )
        if self._target == CompareCompareTarget.VALUE:
            if not isinstance(other, (str, bytes, bytearray)):
                raise TypeError("expect (str, bytes) got '%s'" % type(other))
            self._value = other
        elif self._target == CompareCompareTarget.VERSION:
            if not isinstance(other, int):
                raise TypeError("expect int got '%s'" % type(other))
            self._version = other
        elif self._target == CompareCompareTarget.MOD:
            if not isinstance(other, int):
                raise TypeError("expect int got '%s'" % type(other))
            self._mod_revision = other
        elif self._target == CompareCompareTarget.CREATE:
            if not isinstance(other, int):
                raise TypeError("expect int got '%s'" % type(other))
            self._create_revision = other
        elif self._target == CompareCompareTarget.LEASE:
            if not isinstance(other, int):
                raise TypeError("expect int got '%s'" % type(other))
            self._lease = other

    def _apply(self, other: Any, result: Any) -> "TxnCompareOp":
        obj = copy.copy(self)
        obj._set_target(other)
        obj._result = result
        return obj

    def __eq__(self, other: Any) -> Any:
        return self._apply(other, CompareCompareResult.EQUAL)

    def __ne__(self, other: Any) -> Any:
        return self._apply(other, CompareCompareResult.NOT_EQUAL)

    def __lt__(self, other: Any) -> Any:
        return self._apply(other, CompareCompareResult.LESS)

    def __gt__(self, other: Any) -> Any:
        return self._apply(other, CompareCompareResult.GREATER)

    def __le__(self, other: Any) -> Any:
        raise NotImplementedError

    def __ge__(self, other: Any) -> Any:
        raise NotImplementedError

    def to_compare(self) -> "dict[str, Any]":
        """The gateway dict of this comparison."""
        data: "dict[str, Any]" = {
            "result": _enum_value(self._result),
            "target": _enum_value(self._target),
            "key": self._key,
        }
        if self._range_end is not None:
            data["range_end"] = self._range_end
        if self._target == CompareCompareTarget.VALUE:
            data["value"] = self._value
        elif self._target == CompareCompareTarget.VERSION:
            data["version"] = self._version
        elif self._target == CompareCompareTarget.MOD:
            data["mod_revision"] = self._mod_revision
        elif self._target == CompareCompareTarget.CREATE:
            data["create_revision"] = self._create_revision
        elif self._target == CompareCompareTarget.LEASE:
            data["lease"] = self._lease
        return data

    def __repr__(self) -> str:
        return "TxnCompareOp(%r)" % (self.to_compare(),)
