"""Argument and answer conversion between the old API and the bridge.

The layer presents every answer as a :mod:`models` object whose
present fields mirror the proto3 JSON the gateway produced: zero
scalars, empty lists and empty bytes are absent. These helpers encode
the arguments the way the gateway encoded them (strings to UTF-8,
integers to their decimal text) and decode the native responses into
that field shape.
"""

import base64
from typing import Any

from etcd3_rpy._native import (
    Alarm,
    DeleteResponse,
    Event,
    GetResponse,
    KeyValue,
    LeaseGrantResponse,
    LeaseKeepAliveResponse,
    LeaseRevokeResponse,
    LeaseTimeToLiveResponse,
    Member,
    Permission,
    PutResponse,
    ResponseHeader,
    TxnResponse,
    UserGetResponse,
    RoleGetResponse,
)

from .models import (
    authpbPermission,
    authpbPermissionType,
    etcdserverpbAlarmMember,
    etcdserverpbAlarmResponse,
    etcdserverpbAlarmType,
    etcdserverpbAuthRoleGetResponse,
    etcdserverpbAuthUserGetResponse,
    etcdserverpbCompactionResponse,
    etcdserverpbDeleteRangeResponse,
    etcdserverpbLeaseGrantResponse,
    etcdserverpbLeaseKeepAliveResponse,
    etcdserverpbLeaseRevokeResponse,
    etcdserverpbLeaseTimeToLiveResponse,
    etcdserverpbMember,
    etcdserverpbMemberAddResponse,
    etcdserverpbMemberListResponse,
    etcdserverpbMemberPromoteResponse,
    etcdserverpbMemberRemoveResponse,
    etcdserverpbMemberUpdateResponse,
    etcdserverpbPutResponse,
    etcdserverpbRangeResponse,
    etcdserverpbResponseHeader,
    etcdserverpbResponseOp,
    etcdserverpbSnapshotResponse,
    etcdserverpbStatusResponse,
    etcdserverpbTxnResponse,
    mvccpbEvent,
    mvccpbKeyValue,
)

__all__ = ["encode_key", "encode_value", "decode_header", "field_dict"]


def encode_key(value: Any) -> bytes:
    """A key the way the gateway sent it: UTF-8 or decimal text."""
    if isinstance(value, (bytes, bytearray)):
        return bytes(value)
    if isinstance(value, str):
        return value.encode("utf-8")
    if isinstance(value, bool):
        raise TypeError("parameter 'key' expects (str, bytes) got '%s'" % type(value))
    if isinstance(value, int):
        return str(value).encode("ascii")
    raise TypeError("parameter 'key' expects (str, bytes) got '%s'" % type(value))


def encode_value(value: Any) -> bytes:
    """A value the way the gateway sent it: UTF-8, decimal text or empty."""
    if value is None:
        return b""
    if isinstance(value, (bytes, bytearray)):
        return bytes(value)
    if isinstance(value, str):
        return value.encode("utf-8")
    if isinstance(value, bool):
        return str(value).encode("ascii")
    if isinstance(value, int):
        return str(value).encode("ascii")
    raise TypeError("parameter 'value' expects (str, bytes, None) got '%s'" % type(value))


def present(value: Any) -> bool:
    """Whether the gateway would have sent this field value."""
    if isinstance(value, bool):
        return value
    if value is None:
        return False
    if isinstance(value, (bytes, bytearray)):
        return bool(value)
    if isinstance(value, str):
        return bool(value)
    if isinstance(value, (list, tuple)):
        return bool(value)
    if isinstance(value, int):
        return value != 0
    return True


def field_dict(**fields: Any) -> "dict[str, Any]":
    """The present fields of a native answer."""
    return {name: value for name, value in fields.items() if present(value)}


def decode_header(header: "ResponseHeader | None") -> "dict[str, Any] | None":
    if header is None:
        return None
    return field_dict(
        cluster_id=header.cluster_id,
        member_id=header.member_id,
        revision=header.revision,
        raft_term=header.raft_term,
    )


def decode_kv(kv: KeyValue) -> "dict[str, Any]":
    return field_dict(
        key=kv.key,
        value=kv.value,
        create_revision=kv.create_revision,
        mod_revision=kv.mod_revision,
        version=kv.version,
        lease=kv.lease,
    )


def decode_event(event: Event) -> "dict[str, Any]":
    data: "dict[str, Any]" = {}
    kv = event.kv
    if kv is not None:
        data["kv"] = decode_kv(kv)
    prev = event.prev_kv
    if prev is not None:
        data["prev_kv"] = decode_kv(prev)
    # PUT is the zero value of the enum: the gateway omitted it, and
    # the old decode read the field as the empty string.
    if event.type == "DELETE":
        data["type"] = event.type
    return data


def _range_response(answer: GetResponse) -> etcdserverpbRangeResponse:
    data: "dict[str, Any]" = {"header": decode_header(answer.header)}
    kvs = [decode_kv(kv) for kv in answer.kvs]
    if kvs:
        data["kvs"] = kvs
    if answer.more:
        data["more"] = True
    if answer.count:
        data["count"] = answer.count
    return etcdserverpbRangeResponse(**data)


def _put_response(answer: PutResponse) -> etcdserverpbPutResponse:
    data: "dict[str, Any]" = {"header": decode_header(answer.header)}
    if answer.prev_kv is not None:
        data["prev_kv"] = decode_kv(answer.prev_kv)
    return etcdserverpbPutResponse(**data)


def _delete_response(answer: DeleteResponse) -> etcdserverpbDeleteRangeResponse:
    data: "dict[str, Any]" = {"header": decode_header(answer.header)}
    if answer.deleted:
        data["deleted"] = answer.deleted
    prev_kvs = [decode_kv(kv) for kv in answer.prev_kvs]
    if prev_kvs:
        data["prev_kvs"] = prev_kvs
    return etcdserverpbDeleteRangeResponse(**data)


def _compaction_response(answer: Any) -> etcdserverpbCompactionResponse:
    return etcdserverpbCompactionResponse(header=decode_header(answer.header))


def _lease_grant_response(answer: LeaseGrantResponse, header: "dict[str, Any]") -> etcdserverpbLeaseGrantResponse:
    data: "dict[str, Any]" = {"header": decode_header(answer.header) or dict(header)}
    data.update(field_dict(ID=answer.id, TTL=answer.ttl))
    return etcdserverpbLeaseGrantResponse(**data)


def _lease_keep_alive_response(answer: LeaseKeepAliveResponse, header: "dict[str, Any]") -> etcdserverpbLeaseKeepAliveResponse:
    data: "dict[str, Any]" = {"header": decode_header(answer.header) or dict(header)}
    data.update(field_dict(ID=answer.id, TTL=answer.ttl))
    return etcdserverpbLeaseKeepAliveResponse(**data)


def _lease_ttl_response(answer: LeaseTimeToLiveResponse, header: "dict[str, Any]") -> etcdserverpbLeaseTimeToLiveResponse:
    data: "dict[str, Any]" = {"header": decode_header(answer.header) or dict(header)}
    data.update(field_dict(ID=answer.id, TTL=answer.ttl, grantedTTL=answer.granted_ttl))
    if answer.keys:
        # the gateway sent the keys as key-value pairs, the value empty
        data["keys"] = [{"key": key} for key in answer.keys]
    return etcdserverpbLeaseTimeToLiveResponse(**data)


def _lease_revoke_response(answer: LeaseRevokeResponse, header: "dict[str, Any]") -> etcdserverpbLeaseRevokeResponse:
    return etcdserverpbLeaseRevokeResponse(header=decode_header(answer.header) or dict(header))


def decode_member(member: Member) -> "dict[str, Any]":
    return field_dict(
        ID=member.id,
        name=member.name,
        peerURLs=list(member.peer_urls),
        clientURLs=list(member.client_urls),
        isLearner=member.is_learner,
    )


def _status_response(status: Any) -> etcdserverpbStatusResponse:
    data: "dict[str, Any]" = {"header": decode_header(status.header)}
    data.update(
        field_dict(
            version=status.version,
            dbSize=status.db_size,
            leader=status.leader,
            raftIndex=status.raft_index,
            raftTerm=status.raft_term,
        )
    )
    return etcdserverpbStatusResponse(**data)


def _permission(permission: Permission) -> authpbPermission:
    perm_type = permission.perm_type
    data: "dict[str, Any]" = {}
    # READ is the zero value of the enum: the gateway omitted it and
    # the old decode read the field as the empty string.
    if perm_type in ("WRITE", "READWRITE"):
        data["permType"] = authpbPermissionType(perm_type)
    if permission.key:
        data["key"] = permission.key
    if permission.range_end:
        data["range_end"] = permission.range_end
    return authpbPermission(**data)


def _alarm_response(alarms: "list[Alarm]", header: "dict[str, Any]") -> etcdserverpbAlarmResponse:
    data: "dict[str, Any]" = {"header": dict(header)}
    decoded = [
        etcdserverpbAlarmMember(**field_dict(memberID=alarm.member_id, alarm=alarm.alarm))
        for alarm in alarms
    ]
    if decoded:
        data["alarms"] = decoded
    return etcdserverpbAlarmResponse(**data)


def _user_get_response(answer: UserGetResponse, header: "dict[str, Any]") -> etcdserverpbAuthUserGetResponse:
    data: "dict[str, Any]" = {"header": decode_header(answer.header) or dict(header)}
    if answer.roles:
        data["roles"] = list(answer.roles)
    return etcdserverpbAuthUserGetResponse(**data)


def _role_get_response(answer: RoleGetResponse, header: "dict[str, Any]") -> etcdserverpbAuthRoleGetResponse:
    data: "dict[str, Any]" = {"header": decode_header(answer.header) or dict(header)}
    perms = [_permission(permission) for permission in answer.permissions]
    if perms:
        data["perm"] = perms
    return etcdserverpbAuthRoleGetResponse(**data)


def _txn_response(answer: TxnResponse) -> etcdserverpbTxnResponse:
    data: "dict[str, Any]" = {"header": decode_header(answer.header)}
    if answer.succeeded:
        data["succeeded"] = True
    responses = [_response_op(item) for item in (answer.responses or [])]
    if responses:
        data["responses"] = responses
    return etcdserverpbTxnResponse(**data)


def _response_op(answer: Any) -> etcdserverpbResponseOp:
    """One ResponseOp: exactly the kind of answer the bridge returned."""
    if isinstance(answer, GetResponse):
        return etcdserverpbResponseOp(response_range=_range_response(answer))
    if isinstance(answer, PutResponse):
        return etcdserverpbResponseOp(response_put=_put_response(answer))
    if isinstance(answer, DeleteResponse):
        return etcdserverpbResponseOp(response_delete_range=_delete_response(answer))
    if isinstance(answer, TxnResponse):
        return etcdserverpbResponseOp(response_txn=_txn_response(answer))
    raise TypeError("unknown transaction answer %r" % (type(answer).__name__,))


def snapshot_chunk(chunk: bytes) -> etcdserverpbSnapshotResponse:
    return etcdserverpbSnapshotResponse(blob=chunk)


def alarm_request_model(member_id: int, alarm: Any) -> "dict[str, Any]":
    return field_dict(memberID=member_id, alarm=alarm)
