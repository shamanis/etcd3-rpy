"""The KV API: put, range, delete_range, compact and txn."""

from typing import Any

from etcd3_rpy._native import Compare, TxnOp

from .._convert import encode_key, encode_value
from ..errors import ErrEmptyKey, ErrLeaseProvided, ErrValueProvided
from ..errors.go_etcd_rpctypes_error import ErrUnknownError
from ..errors.go_grpc_codes import GRPCCode, codeText
from ..errors.go_grpc_gateway_errors import HTTPStatusFromCode
from ..models import RangeRequestSortOrder, RangeRequestSortTarget
from ..utils import check_param, incr_last_byte
from .base import BaseAPI

__all__ = ["KVAPI"]


def _enum_value(value: Any) -> Any:
    from enum import Enum

    if isinstance(value, Enum):
        return value.value
    return value


class KVAPI(BaseAPI):
    """The key-value operations of the old gateway."""

    def put(
        self,
        key: Any,
        value: Any,
        lease: int = 0,
        prev_kv: bool = False,
        ignore_value: bool = False,
        ignore_lease: bool = False,
        txn_obj: bool = False,
    ) -> Any:
        """Put the given key into the key-value store."""
        if not isinstance(key, (str, bytes, bytearray)) and not isinstance(key, int):
            raise TypeError("parameter 'key' expects (str, bytes) got '%s'" % type(key))
        data: "dict[str, Any]" = {
            "key": key,
            "value": value,
            "lease": lease,
            "prev_kv": prev_kv,
            "ignore_value": ignore_value,
            "ignore_lease": ignore_lease,
        }
        data = {name: item for name, item in data.items() if item is not None}
        if txn_obj:
            return {"request_put": data}
        key_bytes = encode_key(data["key"])
        value_bytes = encode_value(data.get("value"))
        if not key_bytes:
            raise ErrEmptyKey()
        if ignore_value and value_bytes:
            raise ErrValueProvided()
        if ignore_lease and data.get("lease"):
            raise ErrLeaseProvided()
        from .._convert import _put_response

        return self._run_decode(
            lambda nc: nc.kv.put(
                key_bytes,
                value_bytes,
                lease=int(data.get("lease", 0) or 0),
                prev_kv=bool(data.get("prev_kv", False)),
                ignore_value=bool(data.get("ignore_value", False)),
                ignore_lease=bool(data.get("ignore_lease", False)),
            ),
            _put_response,
        )

    @check_param(at_least_one_of=["key", "all"], at_most_one_of=["range_end", "prefix", "all"])
    def range(
        self,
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
        prefix: bool = False,
        all: bool = False,
        txn_obj: bool = False,
    ) -> Any:
        """Range gets the keys in the range from the key-value store."""
        if all:
            key = range_end = "\0"
        if prefix:
            range_end = incr_last_byte(encode_key(key))
        data: "dict[str, Any]" = {
            "key": key,
            "range_end": range_end,
            "limit": limit,
            "revision": revision,
            "sort_order": sort_order,
            "sort_target": sort_target,
            "serializable": serializable,
            "keys_only": keys_only,
            "count_only": count_only,
            "min_mod_revision": min_mod_revision,
            "max_mod_revision": max_mod_revision,
            "min_create_revision": min_create_revision,
            "max_create_revision": max_create_revision,
        }
        data = {name: item for name, item in data.items() if item is not None}
        if txn_obj:
            return {"request_range": data}
        key_bytes = encode_key(data["key"])
        if not key_bytes:
            raise ErrEmptyKey()
        revision_arg = data.get("revision")
        if revision_arg is not None and revision_arg <= 0:
            revision_arg = None  # zero or negative: the newest state
        from .._convert import _range_response

        return self._run_decode(
            lambda nc: nc.kv.get_range(
                key_bytes,
                range_end=encode_key(data["range_end"]) if data.get("range_end") is not None else None,
                prefix=False,
                limit=data.get("limit") or None,
                revision=revision_arg,
                sort_order=_enum_value(data.get("sort_order")) or "NONE",
                sort_target=_enum_value(data.get("sort_target")) or "KEY",
                serializable=bool(data.get("serializable", False)),
                keys_only=bool(data.get("keys_only", False)),
                count_only=bool(data.get("count_only", False)),
                min_mod_revision=data.get("min_mod_revision"),
                max_mod_revision=data.get("max_mod_revision"),
                min_create_revision=data.get("min_create_revision"),
                max_create_revision=data.get("max_create_revision"),
            ),
            _range_response,
        )

    @check_param(at_least_one_of=["key", "all"], at_most_one_of=["range_end", "prefix", "all"])
    def delete_range(
        self,
        key: Any = None,
        range_end: Any = None,
        prev_kv: bool = False,
        prefix: bool = False,
        all: bool = False,
        txn_obj: bool = False,
    ) -> Any:
        """Delete the given range from the key-value store."""
        if all:
            key = range_end = "\0"
        if prefix:
            range_end = incr_last_byte(encode_key(key))
        data: "dict[str, Any]" = {
            "key": key,
            "range_end": range_end,
            "prev_kv": prev_kv,
        }
        data = {name: item for name, item in data.items() if item is not None}
        if txn_obj:
            return {"request_delete_range": data}
        key_bytes = encode_key(data["key"])
        if not key_bytes:
            raise ErrEmptyKey()
        from .._convert import _delete_response

        return self._run_decode(
            lambda nc: nc.kv.delete(
                key_bytes,
                range_end=encode_key(data["range_end"]) if data.get("range_end") is not None else None,
                prefix=False,
                prev_kv=bool(data.get("prev_kv", False)),
            ),
            _delete_response,
        )

    def compact(self, revision: int, physical: bool = False) -> Any:
        """Compact the key-value store through the given revision."""
        from .._convert import _compaction_response

        return self._run_decode(lambda nc: nc.kv.compact(int(revision), physical=physical), _compaction_response)

    def txn(self, compare: Any = None, success: Any = None, failure: Any = None) -> Any:
        """Txn processes multiple requests in a single transaction."""
        native_compare = [_build_compare(item) for item in (compare or [])]
        native_success = [_build_op(item) for item in (success or [])]
        native_failure = [_build_op(item) for item in (failure or [])]
        from .._convert import _txn_response

        return self._run_decode(
            lambda nc: nc.kv.txn(compare=native_compare, success=native_success, failure=native_failure),
            _txn_response,
        )


def _build_compare(item: Any) -> Compare:
    """One comparison: the gateway dict, or a TxnCompareOp's dict."""
    if hasattr(item, "to_compare"):
        item = item.to_compare()
    if not isinstance(item, dict):
        raise TypeError("a compare dict expected, got '%s'" % type(item))
    result = item.get("result", "EQUAL")
    target = item.get("target", "VERSION")
    key = encode_key(item.get("key", ""))
    range_end = item.get("range_end")
    range_end_bytes = encode_key(range_end) if range_end is not None else None
    if target == "VERSION":
        return Compare.version(key, result, int(item.get("version", 0)), range_end=range_end_bytes)
    if target == "CREATE":
        return Compare.create_revision(key, result, int(item.get("create_revision", 0)), range_end=range_end_bytes)
    if target == "MOD":
        return Compare.mod_revision(key, result, int(item.get("mod_revision", 0)), range_end=range_end_bytes)
    if target == "VALUE":
        return Compare.value(key, result, encode_value(item.get("value")), range_end=range_end_bytes)
    if target == "LEASE":
        return Compare.lease(key, result, int(item.get("lease", 0)), range_end=range_end_bytes)
    raise ErrUnknownError("invalid compare target '%s'" % (target,), GRPCCode.InvalidArgument, 400)


def _build_op(item: Any) -> TxnOp:
    """One operation: the ``request_*`` gateway dict."""
    if not isinstance(item, dict) or len(item) != 1:
        raise ErrUnknownError(
            "unknown transaction operation %r" % (list(item) if isinstance(item, dict) else item,),
            GRPCCode.InvalidArgument,
            400,
        )
    kind, fields = next(iter(item.items()))
    if kind == "request_put":
        key = encode_key(fields.get("key", ""))
        if not key:
            raise ErrEmptyKey()
        return TxnOp.put(
            key,
            encode_value(fields.get("value")),
            lease=int(fields.get("lease", 0) or 0),
            prev_kv=bool(fields.get("prev_kv", False)),
            ignore_value=bool(fields.get("ignore_value", False)),
            ignore_lease=bool(fields.get("ignore_lease", False)),
        )
    if kind == "request_range":
        key = encode_key(fields.get("key", ""))
        if not key:
            raise ErrEmptyKey()
        return TxnOp.get(
            key,
            range_end=encode_key(fields["range_end"]) if fields.get("range_end") is not None else None,
            prefix=bool(fields.get("prefix", False)),
            limit=fields.get("limit") or None,
            revision=fields.get("revision") if (fields.get("revision") or 0) > 0 else None,
            sort_order=_enum_value(fields.get("sort_order")) or "NONE",
            sort_target=_enum_value(fields.get("sort_target")) or "KEY",
            serializable=bool(fields.get("serializable", False)),
            keys_only=bool(fields.get("keys_only", False)),
            count_only=bool(fields.get("count_only", False)),
            min_mod_revision=fields.get("min_mod_revision"),
            max_mod_revision=fields.get("max_mod_revision"),
            min_create_revision=fields.get("min_create_revision"),
            max_create_revision=fields.get("max_create_revision"),
        )
    if kind == "request_delete_range":
        key = encode_key(fields.get("key", ""))
        if not key:
            raise ErrEmptyKey()
        return TxnOp.delete(
            key,
            range_end=encode_key(fields["range_end"]) if fields.get("range_end") is not None else None,
            prefix=bool(fields.get("prefix", False)),
            prev_kv=bool(fields.get("prev_kv", False)),
        )
    if kind == "request_txn":
        inner = fields or {}
        return TxnOp.txn(
            compare=[_build_compare(entry) for entry in (inner.get("compare") or [])],
            success=[_build_op(entry) for entry in (inner.get("success") or [])],
            failure=[_build_op(entry) for entry in (inner.get("failure") or [])],
        )
    raise ErrUnknownError("unknown transaction operation '%s'" % (kind,), GRPCCode.InvalidArgument, 400)
