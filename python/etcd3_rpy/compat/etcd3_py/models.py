"""The response models, shaped like the old gateway's JSON.

etcd3-py decoded every gateway answer into objects whose classes bore
the swagger definition names (``etcdserverpbRangeResponse``,
``mvccpbKeyValue``...), with every schema attribute present: absent
scalars read ``0``/``False``/``''``, absent lists read ``None``,
absent messages read as an empty model. The proto3 JSON encoding omits
zero values, so ``in`` and iteration saw only the fields the server
actually sent — ``'kvs' not in r`` for an empty read, ``'succeeded'
not in r`` for a failed transaction comparison.

This module rebuilds that shape over the native answers: each model
class declares a field table, and the attribute/``in``/iteration/
repr semantics match the old ones. Enum fields decode from their
member names; a zero-valued enum is absent and reads ``''``.
"""

import enum
from typing import Any, ClassVar

__all__ = ["EtcdModel", "name_to_model"]

_MISSING = object()


class EtcdModel:
    """The base of the response models.

    Subclasses declare ``_fields`` — an ordered mapping from the
    gateway field name to a :class:`_Field`. Every field name becomes
    an attribute; ``in``, iteration and ``repr`` work on the fields
    present in the decoded data, like the proto3 JSON the gateway
    produced.
    """

    _fields: ClassVar["dict[str, _Field]"]

    def __init__(self, **data: Any) -> None:
        present: "dict[str, Any]" = {}
        for name, field in type(self)._fields.items():
            value = data.get(name, _MISSING)
            decoded = field.absent() if value is _MISSING else field.decode(value)
            setattr(self, name, decoded)
            if value is not _MISSING:
                present[name] = decoded
        self._present = present

    # -- the presence semantics ------------------------------------------

    def __contains__(self, name: object) -> bool:
        return name in self._present

    def __iter__(self) -> "Any":
        return iter(list(self._present))

    def keys(self) -> "list[str]":
        return list(self._present)

    def get(self, name: str, default: Any = None) -> Any:
        return self._present.get(name, default)

    def __repr__(self) -> str:
        parts = ", ".join("%s=%r" % (name, self._present[name]) for name in self._present)
        return "%s(%s)" % (type(self).__name__, parts)

    def __eq__(self, other: object) -> bool:
        if not isinstance(other, EtcdModel):
            return NotImplemented
        return type(other) is type(self) and repr(other) == repr(self)

    def __ne__(self, other: object) -> bool:
        result = self.__eq__(other)
        if result is NotImplemented:
            return bool(result)
        return not result

    def __hash__(self) -> int:  # pragma: no cover - identity hash
        return id(self)

    def as_dict(self) -> "dict[str, Any]":
        """The present fields, recursively — the gateway's answer."""
        return {name: _plain(getattr(self, name)) for name in self._present}

    @classmethod
    def decode(cls, data: "dict[str, Any] | None") -> "EtcdModel":
        """Build one model from the dict of present fields."""
        return cls(**(data or {}))


def _plain(value: Any) -> Any:
    if isinstance(value, EtcdModel):
        return value.as_dict()
    if isinstance(value, enum.Enum):
        return value.value
    if isinstance(value, list):
        return [_plain(item) for item in value]
    return value


class _Field:
    """One field of a model: how to decode it and what absence reads."""

    __slots__ = ("cls", "kind")

    def __init__(self, kind: str, cls: "Any" = None) -> None:
        self.kind = kind  # int, str, bool, bytes, enum, message, list
        self.cls = cls

    def absent(self) -> Any:
        if self.kind == "list":
            return None
        if self.kind == "message":
            return self.cls()  # an empty model, every field defaulted
        if self.kind == "int":
            return 0
        if self.kind == "bool":
            return False
        if self.kind == "bytes":
            return b""
        return ""  # str and enums read ''

    def decode(self, value: Any) -> Any:
        if self.kind == "list":
            if value is None:
                return None
            item_cls = self.cls
            if isinstance(item_cls, type) and issubclass(item_cls, EtcdModel):
                return [item if isinstance(item, item_cls) else item_cls(**item) for item in value]
            if item_cls is bytes:
                return [bytes(item) for item in value]
            return list(value)
        if self.kind == "message":
            if isinstance(value, self.cls):
                return value
            return self.cls(**(value or {}))
        if self.kind == "enum":
            if isinstance(value, str):
                try:
                    return self.cls(value)
                except ValueError:
                    return value
            return value
        if self.kind == "bytes":
            if isinstance(value, (bytes, bytearray)):
                return bytes(value)
            if isinstance(value, str):
                import base64

                return base64.b64decode(value)
            return bytes(value)
        if self.kind == "int":
            # int64/uint64 came as strings over the gateway.
            return value if isinstance(value, int) else int(value)
        if self.kind == "bool":
            return bool(value)
        return value


_SCALAR_KINDS = {int: "int", str: "str", bool: "bool", bytes: "bytes", float: "int"}


def _fields(**specs: "Any") -> "dict[str, _Field]":
    """The field table of a model: ``key=bytes, header=Header, kvs=[KeyValue]``.

    A bare type is a scalar; a bare enum class is an enum; a model
    class is a message field; a list marks an array of that item type.
    """
    out: "dict[str, _Field]" = {}
    for name, spec in specs.items():
        if isinstance(spec, _Field):
            out[name] = spec
        elif isinstance(spec, list):
            out[name] = _Field("list", spec[0])
        elif isinstance(spec, type) and issubclass(spec, enum.Enum):
            out[name] = _Field("enum", spec)
        elif isinstance(spec, type) and issubclass(spec, EtcdModel):
            out[name] = _Field("message", spec)
        elif spec in _SCALAR_KINDS:
            out[name] = _Field(_SCALAR_KINDS[spec])
        else:
            raise TypeError("unknown field spec %r" % (spec,))
    return out


name_to_model: "dict[str, Any]" = {}


class _ModelMeta(type):
    """Register every model class by its swagger definition name."""

    def __new__(
        mcs, name: str, bases: "tuple[type, ...]", ns: "dict[str, Any]"
    ) -> "type":
        cls = super().__new__(mcs, name, bases, ns)
        if "_fields" in ns:
            name_to_model[name] = cls
        return cls


class BaseModel(EtcdModel, metaclass=_ModelMeta):
    """The base of the named response models."""


# --- the enums of the 3.3 schema -----------------------------------------


class AlarmRequestAlarmAction(enum.Enum):
    GET = "GET"
    ACTIVATE = "ACTIVATE"
    DEACTIVATE = "DEACTIVATE"


class CompareCompareResult(enum.Enum):
    EQUAL = "EQUAL"
    GREATER = "GREATER"
    LESS = "LESS"
    NOT_EQUAL = "NOT_EQUAL"


class CompareCompareTarget(enum.Enum):
    VERSION = "VERSION"
    CREATE = "CREATE"
    MOD = "MOD"
    VALUE = "VALUE"
    LEASE = "LEASE"


class EventEventType(enum.Enum):
    PUT = "PUT"
    DELETE = "DELETE"


class RangeRequestSortOrder(enum.Enum):
    NONE = "NONE"
    ASCEND = "ASCEND"
    DESCEND = "DESCEND"


class RangeRequestSortTarget(enum.Enum):
    KEY = "KEY"
    VERSION = "VERSION"
    CREATE = "CREATE"
    MOD = "MOD"
    VALUE = "VALUE"


class WatchCreateRequestFilterType(enum.Enum):
    NOPUT = "NOPUT"
    NODELETE = "NODELETE"


class authpbPermissionType(enum.Enum):
    READ = "READ"
    WRITE = "WRITE"
    READWRITE = "READWRITE"


class etcdserverpbAlarmType(enum.Enum):
    NONE = "NONE"
    NOSPACE = "NOSPACE"
    CORRUPT = "CORRUPT"


name_to_model.update(
    {
        "AlarmRequestAlarmAction": AlarmRequestAlarmAction,
        "CompareCompareResult": CompareCompareResult,
        "CompareCompareTarget": CompareCompareTarget,
        "EventEventType": EventEventType,
        "RangeRequestSortOrder": RangeRequestSortOrder,
        "RangeRequestSortTarget": RangeRequestSortTarget,
        "WatchCreateRequestFilterType": WatchCreateRequestFilterType,
        "authpbPermissionType": authpbPermissionType,
        "etcdserverpbAlarmType": etcdserverpbAlarmType,
    }
)


# --- the messages of the 3.3 schema ---------------------------------------


class etcdserverpbResponseHeader(BaseModel):
    _fields = _fields(cluster_id=int, member_id=int, revision=int, raft_term=int)


class mvccpbKeyValue(BaseModel):
    _fields = _fields(
        key=bytes,
        value=bytes,
        create_revision=int,
        mod_revision=int,
        version=int,
        lease=int,
    )


class mvccpbEvent(BaseModel):
    _fields = _fields(kv=mvccpbKeyValue, prev_kv=mvccpbKeyValue, type=EventEventType)


class authpbPermission(BaseModel):
    _fields = _fields(permType=authpbPermissionType, key=bytes, range_end=bytes)


class etcdserverpbRangeResponse(BaseModel):
    _fields = _fields(header=etcdserverpbResponseHeader, kvs=[mvccpbKeyValue], more=bool, count=int)


class etcdserverpbPutResponse(BaseModel):
    _fields = _fields(header=etcdserverpbResponseHeader, prev_kv=mvccpbKeyValue)


class etcdserverpbDeleteRangeResponse(BaseModel):
    _fields = _fields(header=etcdserverpbResponseHeader, deleted=int, prev_kvs=[mvccpbKeyValue])


class etcdserverpbCompactionResponse(BaseModel):
    _fields = _fields(header=etcdserverpbResponseHeader)


class etcdserverpbTxnResponse(BaseModel):
    _fields = _fields(header=etcdserverpbResponseHeader, succeeded=bool, responses=[None])


class etcdserverpbResponseOp(BaseModel):
    _fields = _fields(
        response_range=etcdserverpbRangeResponse,
        response_put=etcdserverpbPutResponse,
        response_delete_range=etcdserverpbDeleteRangeResponse,
        response_txn=etcdserverpbTxnResponse,
    )


etcdserverpbTxnResponse._fields = _fields(
    header=etcdserverpbResponseHeader, succeeded=bool, responses=[etcdserverpbResponseOp]
)


class etcdserverpbLeaseGrantResponse(BaseModel):
    _fields = _fields(header=etcdserverpbResponseHeader, ID=int, TTL=int)


class etcdserverpbLeaseKeepAliveResponse(BaseModel):
    _fields = _fields(header=etcdserverpbResponseHeader, ID=int, TTL=int)


class etcdserverpbLeaseTimeToLiveResponse(BaseModel):
    _fields = _fields(
        header=etcdserverpbResponseHeader, ID=int, TTL=int, grantedTTL=int, keys=[mvccpbKeyValue]
    )


class etcdserverpbLeaseRevokeResponse(BaseModel):
    _fields = _fields(header=etcdserverpbResponseHeader)


class etcdserverpbMember(BaseModel):
    _fields = _fields(ID=int, name=str, peerURLs=[str], clientURLs=[str], isLearner=bool)


class etcdserverpbMemberAddResponse(BaseModel):
    _fields = _fields(header=etcdserverpbResponseHeader, member=etcdserverpbMember, members=[etcdserverpbMember])


class etcdserverpbMemberListResponse(BaseModel):
    _fields = _fields(header=etcdserverpbResponseHeader, members=[etcdserverpbMember])


class etcdserverpbMemberUpdateResponse(BaseModel):
    _fields = _fields(header=etcdserverpbResponseHeader, members=[etcdserverpbMember])


class etcdserverpbMemberRemoveResponse(BaseModel):
    _fields = _fields(header=etcdserverpbResponseHeader, members=[etcdserverpbMember])


class etcdserverpbMemberPromoteResponse(BaseModel):
    _fields = _fields(header=etcdserverpbResponseHeader, members=[etcdserverpbMember])


class etcdserverpbStatusResponse(BaseModel):
    # The 3.3-era schema the old client shipped: the newer fields the
    # server sends are dropped, exactly as the old decode dropped them.
    _fields = _fields(
        header=etcdserverpbResponseHeader,
        version=str,
        dbSize=int,
        leader=int,
        raftIndex=int,
        raftTerm=int,
    )


class etcdserverpbDefragmentResponse(BaseModel):
    _fields = _fields(header=etcdserverpbResponseHeader)


class etcdserverpbAlarmMember(BaseModel):
    _fields = _fields(memberID=int, alarm=etcdserverpbAlarmType)


class etcdserverpbAlarmResponse(BaseModel):
    _fields = _fields(header=etcdserverpbResponseHeader, alarms=[etcdserverpbAlarmMember])


class etcdserverpbAlarmRequest(BaseModel):
    _fields = _fields(action=AlarmRequestAlarmAction, memberID=int, alarm=etcdserverpbAlarmType)


class etcdserverpbSnapshotResponse(BaseModel):
    _fields = _fields(header=etcdserverpbResponseHeader, remaining_bytes=int, blob=bytes)


class etcdserverpbWatchResponse(BaseModel):
    _fields = _fields(
        header=etcdserverpbResponseHeader,
        watch_id=int,
        created=bool,
        canceled=bool,
        cancel_reason=str,
        compact_revision=int,
        fragment=bool,
        events=[mvccpbEvent],
    )


class etcdserverpbAuthUserAddResponse(BaseModel):
    _fields = _fields(header=etcdserverpbResponseHeader)


class etcdserverpbAuthUserGetResponse(BaseModel):
    _fields = _fields(header=etcdserverpbResponseHeader, roles=[str])


class etcdserverpbAuthUserListResponse(BaseModel):
    _fields = _fields(header=etcdserverpbResponseHeader, users=[str])


class etcdserverpbAuthUserDeleteResponse(BaseModel):
    _fields = _fields(header=etcdserverpbResponseHeader)


class etcdserverpbAuthUserChangePasswordResponse(BaseModel):
    _fields = _fields(header=etcdserverpbResponseHeader)


class etcdserverpbAuthUserGrantRoleResponse(BaseModel):
    _fields = _fields(header=etcdserverpbResponseHeader)


class etcdserverpbAuthUserRevokeRoleResponse(BaseModel):
    _fields = _fields(header=etcdserverpbResponseHeader)


class etcdserverpbAuthRoleAddResponse(BaseModel):
    _fields = _fields(header=etcdserverpbResponseHeader)


class etcdserverpbAuthRoleGetResponse(BaseModel):
    _fields = _fields(header=etcdserverpbResponseHeader, perm=[authpbPermission])


class etcdserverpbAuthRoleListResponse(BaseModel):
    _fields = _fields(header=etcdserverpbResponseHeader, roles=[str])


class etcdserverpbAuthRoleDeleteResponse(BaseModel):
    _fields = _fields(header=etcdserverpbResponseHeader)


class etcdserverpbAuthRoleGrantPermissionResponse(BaseModel):
    _fields = _fields(header=etcdserverpbResponseHeader)


class etcdserverpbAuthRoleRevokePermissionResponse(BaseModel):
    _fields = _fields(header=etcdserverpbResponseHeader)


class etcdserverpbAuthEnableResponse(BaseModel):
    _fields = _fields(header=etcdserverpbResponseHeader)


class etcdserverpbAuthDisableResponse(BaseModel):
    _fields = _fields(header=etcdserverpbResponseHeader)

