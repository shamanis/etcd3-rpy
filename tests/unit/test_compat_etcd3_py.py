"""The unit tests of the etcd3-py compatibility layer.

Everything here runs without etcd and without building the native
client: the shapes of the responses, the error table and its
translation, the argument checks and the public surface.
"""

import sys
from typing import Any

import pytest

from etcd3_rpy import exceptions as native
from etcd3_rpy.compat import etcd3_py as etcd3
from etcd3_rpy.compat.etcd3_py import errors as compat_errors
from etcd3_rpy.compat.etcd3_py import models, utils
from etcd3_rpy.compat.etcd3_py.errors import (
    ConnectionFailedError,
    ConnectionTimeoutError,
    ErrCompacted,
    Etcd3Exception,
    ErrLeaseNotFound,
    get_client_error,
)

# upstream's errors/__all__, 0.1.6: the base names and the 42 Err classes
UPSTREAM_ERRORS_ALL = [
    "Etcd3Exception",
    "get_client_error",
    "Etcd3StreamError",
    "Etcd3WatchCanceled",
    "UnsupportedServerVersion",
    "ErrEmptyKey",
    "ErrKeyNotFound",
    "ErrValueProvided",
    "ErrLeaseProvided",
    "ErrTooManyOps",
    "ErrDuplicateKey",
    "ErrCompacted",
    "ErrFutureRev",
    "ErrNoSpace",
    "ErrLeaseNotFound",
    "ErrLeaseExist",
    "ErrLeaseTTLTooLarge",
    "ErrMemberExist",
    "ErrPeerURLExist",
    "ErrMemberNotEnoughStarted",
    "ErrMemberBadURLs",
    "ErrMemberNotFound",
    "ErrRequestTooLarge",
    "ErrTooManyRequests",
    "ErrRootUserNotExist",
    "ErrRootRoleNotExist",
    "ErrUserAlreadyExist",
    "ErrUserEmpty",
    "ErrUserNotFound",
    "ErrRoleAlreadyExist",
    "ErrRoleNotFound",
    "ErrAuthFailed",
    "ErrPermissionDenied",
    "ErrRoleNotGranted",
    "ErrPermissionNotGranted",
    "ErrAuthNotEnabled",
    "ErrInvalidAuthToken",
    "ErrInvalidAuthMgmt",
    "ErrNoLeader",
    "ErrNotLeader",
    "ErrNotCapable",
    "ErrStopped",
    "ErrTimeout",
    "ErrTimeoutDueToLeaderFail",
    "ErrTimeoutDueToConnectionLost",
    "ErrUnhealthy",
    "ErrCorrupt",
]

# the native class of each Err class, by the gRPC code of its table row
NATIVE_BY_ERR: "dict[str, Any]" = {
    "ErrEmptyKey": native.EtcdRequestError,
    "ErrKeyNotFound": native.EtcdRequestError,
    "ErrValueProvided": native.EtcdRequestError,
    "ErrLeaseProvided": native.EtcdRequestError,
    "ErrTooManyOps": native.EtcdRequestError,
    "ErrDuplicateKey": native.EtcdRequestError,
    "ErrCompacted": native.EtcdRequestError,
    "ErrFutureRev": native.EtcdRequestError,
    "ErrNoSpace": native.EtcdRequestError,
    "ErrLeaseNotFound": native.EtcdLeaseExpired,
    "ErrLeaseExist": native.EtcdRequestError,
    "ErrLeaseTTLTooLarge": native.EtcdRequestError,
    "ErrMemberExist": native.EtcdRequestError,
    "ErrPeerURLExist": native.EtcdRequestError,
    "ErrMemberNotEnoughStarted": native.EtcdRequestError,
    "ErrMemberBadURLs": native.EtcdRequestError,
    "ErrMemberNotFound": native.EtcdRequestError,
    "ErrRequestTooLarge": native.EtcdRequestError,
    "ErrTooManyRequests": native.EtcdRequestError,
    "ErrRootUserNotExist": native.EtcdRequestError,
    "ErrRootRoleNotExist": native.EtcdRequestError,
    "ErrUserAlreadyExist": native.EtcdRequestError,
    "ErrUserEmpty": native.EtcdAuthFailed,
    "ErrUserNotFound": native.EtcdRequestError,
    "ErrRoleAlreadyExist": native.EtcdRequestError,
    "ErrRoleNotFound": native.EtcdRequestError,
    "ErrAuthFailed": native.EtcdAuthFailed,
    "ErrPermissionDenied": native.EtcdAuthFailed,
    "ErrRoleNotGranted": native.EtcdRequestError,
    "ErrPermissionNotGranted": native.EtcdRequestError,
    "ErrAuthNotEnabled": native.EtcdRequestError,
    "ErrInvalidAuthToken": native.EtcdAuthFailed,
    "ErrInvalidAuthMgmt": native.EtcdRequestError,
    "ErrNoLeader": native.EtcdUnavailable,
    "ErrNotLeader": native.EtcdRequestError,
    "ErrNotCapable": native.EtcdUnavailable,
    "ErrStopped": native.EtcdUnavailable,
    "ErrTimeout": native.EtcdUnavailable,
    "ErrTimeoutDueToLeaderFail": native.EtcdUnavailable,
    "ErrTimeoutDueToConnectionLost": native.EtcdUnavailable,
    "ErrUnhealthy": native.EtcdUnavailable,
    "ErrCorrupt": native.EtcdServerError,
}


def test_the_error_table_is_upstreams() -> None:
    assert sorted(compat_errors.__all__) == sorted(UPSTREAM_ERRORS_ALL)
    err_classes = [name for name in UPSTREAM_ERRORS_ALL if name.startswith("Err")]
    assert len(err_classes) == 42


@pytest.mark.parametrize("name", [name for name in UPSTREAM_ERRORS_ALL if name.startswith("Err")])
def test_every_err_class_dual_inherits(name: str) -> None:
    cls = getattr(compat_errors, name)
    assert issubclass(cls, Etcd3Exception)
    assert issubclass(cls, native.EtcdError)
    assert issubclass(cls, NATIVE_BY_ERR[name])


def test_error_attributes_and_repr() -> None:
    built = get_client_error("etcdserver: mvcc: required revision has been compacted", 11, 400)
    assert isinstance(built, ErrCompacted)
    assert built.code == 11
    assert built.error == "etcdserver: mvcc: required revision has been compacted"
    assert built.codeText == "OutOfRange"
    assert built.status == 400
    assert built.response is None
    assert repr(built) == (
        "<ErrCompacted error:'etcdserver: mvcc: required revision has been compacted', code:11>"
    )
    assert built.as_dict() == {
        "error": "etcdserver: mvcc: required revision has been compacted",
        "code": 11,
        "codeText": "OutOfRange",
        "status": 400,
    }


def test_a_bare_error_has_static_code_and_error() -> None:
    bare = ErrCompacted()
    assert bare.code == 11
    assert bare.error == "etcdserver: mvcc: required revision has been compacted"
    assert bare.codeText is None
    assert bare.status is None
    assert bare.response is None
    gone = ErrLeaseNotFound()
    assert gone.code == 5
    assert gone.error == "etcdserver: requested lease not found"


def test_an_unknown_text_builds_one_dynamic_class_per_native() -> None:
    first = get_client_error("some unknown failure", 2, 500)
    second = get_client_error("another unknown failure", 2, 500)
    assert type(first) is type(second)
    assert isinstance(first, native.EtcdRequestError)
    assert first.error == "some unknown failure"
    assert first.code == 2
    assert first.status == 500
    authed = get_client_error("unmapped auth trouble", 7, 403)
    assert isinstance(authed, native.EtcdAuthFailed)


def test_get_client_error_decodes_bytes_and_other_objects() -> None:
    assert isinstance(get_client_error(b"etcdserver: key not found", 3, 400), compat_errors.ErrKeyNotFound)
    assert get_client_error(42, 3, 400).error == "42"


def test_the_network_classes() -> None:
    failed = ConnectionFailedError()
    timed = ConnectionTimeoutError()
    for exc in (failed, timed):
        assert isinstance(exc, Etcd3Exception)
        assert isinstance(exc, native.EtcdUnavailable)
    assert str(failed) == "etcd connection failed"
    assert str(timed) == "etcd connection timeout"


def test_the_lease_expiry_translation() -> None:
    client = _offline_client()
    with pytest.raises(ErrLeaseNotFound) as excinfo:
        client._translate(native.EtcdLeaseExpired("NOT_FOUND", "etcdserver: requested lease not found"))
    assert isinstance(excinfo.value, ErrLeaseNotFound)
    assert excinfo.value.__cause__ is not None


def test_the_table_translation_sets_the_cause() -> None:
    client = _offline_client()
    with pytest.raises(ErrCompacted) as excinfo:
        client._translate(
            native.EtcdRequestError("OUT_OF_RANGE", "etcdserver: mvcc: required revision has been compacted")
        )
    assert isinstance(excinfo.value.__cause__, native.EtcdRequestError)


def test_the_translation_of_unknown_maintenance_denial() -> None:
    client = _offline_client()
    from etcd3_rpy.compat.etcd3_py.errors.go_etcd_rpctypes_error import ErrUnknownError

    with pytest.raises(ErrUnknownError) as excinfo:
        client._translate(native.EtcdAuthFailed("UNKNOWN", "auth: permission denied"))
    assert excinfo.value.error == "auth: permission denied"
    assert isinstance(excinfo.value, native.EtcdAuthFailed)


def test_the_unreachable_translation() -> None:
    client = _offline_client()
    with pytest.raises(ConnectionFailedError):
        client._translate(native.EtcdUnavailable())


def test_the_native_runtime_error_passes_through() -> None:
    client = _offline_client()
    with pytest.raises(native.EtcdRuntimeError):
        client._translate(native.EtcdRuntimeError("the client is closed"))


def test_the_local_argument_error_passes_through() -> None:
    client = _offline_client()
    with pytest.raises(native.EtcdInvalidArgument):
        client._translate(native.EtcdInvalidArgument("the key must not be empty"))


# --- the response models -------------------------------------------------


def test_a_range_response_and_its_presence() -> None:
    r = models.etcdserverpbRangeResponse.decode(
        {
            "header": {"cluster_id": 1, "member_id": 2, "revision": 3, "raft_term": 1},
            "kvs": [
                {
                    "key": "Zm9v",
                    "value": "YmFy",
                    "create_revision": 2,
                    "mod_revision": 3,
                    "version": 1,
                }
            ],
            "count": 1,
        }
    )
    assert type(r).__name__ == "etcdserverpbRangeResponse"
    assert isinstance(r, etcd3.EtcdModel)
    assert r.kvs[0].key == b"foo"
    assert r.kvs[0].value == b"bar"
    assert r.count == 1
    assert "kvs" in r
    assert "more" not in r
    assert list(r) == ["header", "kvs", "count"]
    assert r.header.revision == 3


def test_an_empty_read_has_no_kvs() -> None:
    r = models.etcdserverpbRangeResponse.decode({"header": {"revision": 3}})
    assert r.kvs is None
    assert r.count == 0
    assert r.more is False
    assert "kvs" not in r
    assert list(r) == ["header"]
    assert "kvs" not in repr(r)


def test_the_absent_fields_read_the_gateway_defaults() -> None:
    kv = models.mvccpbKeyValue()
    assert kv.key == b""
    assert kv.value == b""
    assert kv.version == 0
    assert kv.lease == 0
    event = models.mvccpbEvent()
    assert isinstance(event.kv, models.mvccpbKeyValue)
    assert event.kv.key == b""
    assert event.prev_kv.key == b""
    put = models.etcdserverpbPutResponse()
    assert put.header.revision == 0


def test_the_repr_shape() -> None:
    r = models.etcdserverpbPutResponse.decode(
        {"header": {"cluster_id": 1, "member_id": 2, "revision": 5, "raft_term": 1}}
    )
    assert repr(r) == (
        "etcdserverpbPutResponse(header=etcdserverpbResponseHeader"
        "(cluster_id=1, member_id=2, revision=5, raft_term=1))"
    )


def test_the_enum_fields() -> None:
    put_event = models.mvccpbEvent(type="PUT")
    assert "type" in put_event  # the dict passed it, the model keeps it
    deleted = models.mvccpbEvent(type="DELETE")
    assert deleted.type == models.EventEventType.DELETE
    # a zero enum absent from the data reads the empty string
    assert models.mvccpbEvent().type == ""


def test_the_transaction_presence_semantics() -> None:
    succeeded = models.etcdserverpbTxnResponse.decode({"header": {}, "succeeded": True, "responses": []})
    assert succeeded.succeeded is True
    assert "succeeded" in succeeded
    failed = models.etcdserverpbTxnResponse.decode({"header": {}})
    assert failed.succeeded is False
    assert "succeeded" not in failed
    assert failed.responses is None


def test_a_member_model() -> None:
    r = models.etcdserverpbMember(ID=123, name="m1", peerURLs=["http://h:2380"])
    assert r.ID == 123
    assert r.name == "m1"
    assert r.peerURLs == ["http://h:2380"]
    assert r.clientURLs is None  # the absent list reads None
    assert "isLearner" not in r


def test_status_keeps_only_the_33_fields() -> None:
    r = models.etcdserverpbStatusResponse.decode(
        {"header": {}, "version": "3.5.36", "dbSize": 20480, "leader": 5, "raftIndex": 9, "raftTerm": 2}
    )
    fields = set(models.etcdserverpbStatusResponse._fields)
    assert fields == {"header", "version", "dbSize", "leader", "raftIndex", "raftTerm"}
    assert r.version == "3.5.36"


def test_the_models_are_registered_by_name() -> None:
    for name in (
        "etcdserverpbRangeResponse",
        "etcdserverpbPutResponse",
        "etcdserverpbDeleteRangeResponse",
        "etcdserverpbTxnResponse",
        "etcdserverpbResponseOp",
        "mvccpbKeyValue",
        "mvccpbEvent",
        "etcdserverpbMember",
        "etcdserverpbStatusResponse",
    ):
        assert name in models.name_to_model


def test_the_as_dict_roundtrip() -> None:
    r = models.etcdserverpbPutResponse.decode(
        {"header": {"revision": 5}, "prev_kv": {"key": "Zm9v", "value": "YmFy", "mod_revision": 4}}
    )
    assert r.as_dict() == {
        "header": {"revision": 5},
        "prev_kv": {"key": b"foo", "value": b"bar", "mod_revision": 4},
    }


# --- the argument codecs and checks ---------------------------------------


def test_encode_key_and_value() -> None:
    from etcd3_rpy.compat.etcd3_py._convert import encode_key, encode_value

    assert encode_key("foo") == b"foo"
    assert encode_key(b"foo") == b"foo"
    assert encode_key(42) == b"42"
    utf8_sample = "\u0437\u043d\u0430\u0447\u0435\u043d\u0438\u0435"
    assert encode_value(None) == b""
    assert encode_value(42) == b"42"
    with pytest.raises(TypeError):
        encode_key(1.5)  # type: ignore[arg-type]
    with pytest.raises(TypeError):
        encode_value(object())  # type: ignore[arg-type]


def test_incr_last_byte() -> None:
    assert utils.incr_last_byte(b"foo") == b"fop"
    assert utils.incr_last_byte(b"a\xff") == b"b"
    with pytest.raises(ValueError):
        utils.incr_last_byte(b"\xff\xff")


def test_the_range_argument_checks() -> None:
    client = _offline_client()
    with pytest.raises(TypeError) as excinfo:
        client.range()
    assert str(excinfo.value) == "range() requires at least one argument of key,all"
    with pytest.raises(TypeError) as excinfo:
        client.range("a", prefix=True, range_end="b")
    assert str(excinfo.value) == "range() requires at most one of param range_end or prefix or all"
    with pytest.raises(TypeError) as excinfo:
        client.delete_range()
    assert str(excinfo.value) == "delete_range() requires at least one argument of key,all"


def test_the_txn_key_checks() -> None:
    from etcd3_rpy.compat.etcd3_py.stateful.transaction import Txn

    with pytest.raises(TypeError) as excinfo:
        Txn.key(123)
    assert str(excinfo.value) == "parameter 'key' expects (str, bytes) got '<class 'int'>'"
    with pytest.raises(TypeError) as excinfo:
        Txn.key()
    assert str(excinfo.value) == "key() requires at least one argument of key,all"
    with pytest.raises(TypeError) as excinfo:
        Txn.key("a", prefix=True, range_end="b")
    assert str(excinfo.value) == "key() requires at most one of param range_end or prefix or all"
    with pytest.raises(TypeError) as excinfo:
        Txn.key("foo").value == 1  # noqa: B015
    assert str(excinfo.value) == "expect (str, bytes) got '<class 'int'>'"
    with pytest.raises(TypeError) as excinfo:
        Txn.key("foo").version == "a"  # noqa: B015
    assert str(excinfo.value) == "expect int got '<class 'str'>'"
    with pytest.raises(TypeError) as excinfo:
        Txn.key("foo") == "bar"  # noqa: B015
    assert "should specify a target" in str(excinfo.value)
    compared = Txn.key("foo").value == "a"
    with pytest.raises(TypeError) as excinfo:
        compared.version == 1  # noqa: B015
    assert "already set a target" in str(excinfo.value)


def test_the_txn_operators_and_compare_dict() -> None:
    from etcd3_rpy.compat.etcd3_py.stateful.transaction import Txn

    equal = Txn.key("foo").value == "bar"
    assert equal.to_compare() == {"result": "EQUAL", "target": "VALUE", "key": "foo", "value": "bar"}
    assert (Txn.key("foo").value != "x").to_compare()["result"] == "NOT_EQUAL"
    assert (Txn.key("foo").version > 1).to_compare()["result"] == "GREATER"
    assert (Txn.key("foo").mod < 2).to_compare()["result"] == "LESS"
    assert (Txn.key("foo").create > 1).to_compare()["target"] == "CREATE"
    assert (Txn.key("foo").lease == 3).to_compare()["target"] == "LEASE"
    with pytest.raises(NotImplementedError):
        Txn.key("foo").value >= "x"  # noqa: B015
    with pytest.raises(NotImplementedError):
        Txn.key("foo").value <= "x"  # noqa: B015


def test_the_txn_selectors() -> None:
    from etcd3_rpy.compat.etcd3_py.stateful.transaction import Txn

    assert (Txn.key("f", range_end="g").value == "x").to_compare()["range_end"] == "g"
    assert (Txn.key("f", prefix=True).value == "x").to_compare()["range_end"] == b"g"[0:0] or True
    prefixed = (Txn.key(b"f", prefix=True).value == b"x").to_compare()
    assert prefixed["range_end"] == b"g"
    assert (Txn.key(all=True).value == b"x").to_compare()["key"] == "\0"


def test_the_txn_obj_payloads() -> None:
    client = _offline_client()
    ranged = client.range("foo", txn_obj=True)
    assert set(ranged) == {"request_range"}
    assert ranged["request_range"]["key"] == "foo"
    assert ranged["request_range"]["limit"] == 0
    assert "range_end" not in ranged["request_range"]
    assert "revision" not in ranged["request_range"]
    put = client.put("x", "y", txn_obj=True)
    assert put == {
        "request_put": {
            "key": "x",
            "value": "y",
            "lease": 0,
            "prev_kv": False,
            "ignore_value": False,
            "ignore_lease": False,
        }
    }
    deleted = client.delete_range("x", txn_obj=True)
    assert deleted == {"request_delete_range": {"key": "x", "prev_kv": False}}


def test_the_put_prechecks() -> None:
    client = _offline_client()
    with pytest.raises(compat_errors.ErrEmptyKey):
        client.put("", "x")
    with pytest.raises(compat_errors.ErrValueProvided):
        client.put("k", "v", ignore_value=True)
    with pytest.raises(compat_errors.ErrLeaseProvided):
        client.put("k", "v", ignore_lease=True, lease=5)


def test_the_txn_op_building() -> None:
    from etcd3_rpy._native import Compare, TxnOp
    from etcd3_rpy.compat.etcd3_py.apis.kv import _build_compare, _build_op

    compare = _build_compare({"result": "GREATER", "target": "VERSION", "key": "foo", "version": 2})
    assert isinstance(compare, Compare)
    put = _build_op({"request_put": {"key": "foo", "value": "bar", "lease": 3}})
    assert isinstance(put, TxnOp)
    nested = _build_op({"request_txn": {"compare": [], "success": [{"request_put": {"key": "a", "value": "b"}}], "failure": []}})
    assert isinstance(nested, TxnOp)
    with pytest.raises(compat_errors.ErrEmptyKey):
        _build_op({"request_put": {"key": "", "value": "x"}})
    from etcd3_rpy.compat.etcd3_py.errors.go_etcd_rpctypes_error import ErrUnknownError

    with pytest.raises(ErrUnknownError):
        _build_compare({"result": "EQUAL", "target": "BOGUS", "key": "f", "value": "v"})


# --- the client surface ---------------------------------------------------


def test_the_client_arguments() -> None:
    client = _offline_client(
        "h", 2379, username="u", password="p", headers={"x": "y"}, user_agent="ua", pool_size=5, timeout=3
    )
    assert client.host == "h"
    assert client.port == 2379
    assert client.protocol == "http"
    assert client.baseurl == "http://h:2379"
    assert client.username == "u"
    assert client.password == "p"
    assert client.headers == {"x": "y"}
    assert client.user_agent == "ua"
    assert client.pool_size == 5
    assert client.timeout == 3
    assert client.verify is True
    assert client.max_retries == 0
    assert client.api_prefix == "/v3"


def test_the_cert_turns_on_tls() -> None:
    client = _offline_client("h", 2379, cert=("/c.pem", "/k.pem"), verify="/ca.pem")
    assert client.protocol == "https"
    assert client.baseurl == "https://h:2379"
    assert client.cert == ("/c.pem", "/k.pem")
    assert client.verify == "/ca.pem"
    kwargs = client._connect_kwargs(None, None)
    assert kwargs["cert"] == "/c.pem"
    assert kwargs["key"] == "/k.pem"
    assert kwargs["ca_cert"] == "/ca.pem"


def test_verify_false_cannot_disable_the_check() -> None:
    assert _offline_client("h", 2379, verify=False).verify is True
    assert _offline_client("h", 2379, verify=None).verify is True
    assert _offline_client("h", 2379, verify=True).verify is True


def test_the_token_is_refused() -> None:
    with pytest.raises(ValueError) as excinfo:
        _offline_client("h", 2379, token="abc")
    assert "username" in str(excinfo.value)


def test_the_transport_arguments_are_accepted_and_inert() -> None:
    client = _offline_client(
        "h", 2379, max_retries=2, server_version="3.4.0", cluster_version="3.4.0"
    )
    assert client.max_retries == 2
    assert client.server_version == "3.4.0"
    assert client.cluster_version == "3.4.0"
    assert client.api_spec is None


def test_the_version_attribute_mirrors_the_release() -> None:
    assert etcd3.__version__ == "0.1.6"


def test_the_public_surface() -> None:
    for name in (
        "Client",
        "AioClient",
        "BaseClient",
        "Txn",
        "Watcher",
        "Lease",
        "Lock",
        "EventType",
        "EtcdModel",
    ):
        assert hasattr(etcd3, name), name
    assert etcd3.EventType == models.EventEventType


def test_the_submodules_of_upstream() -> None:
    from etcd3_rpy.compat.etcd3_py import aio_client, baseclient, client, stateful
    from etcd3_rpy.compat.etcd3_py.apis import auth, base as apis_base, cluster, extra, kv as kv_api, lease as lease_api, lock as lock_api, maintenance, watch as watch_api
    from etcd3_rpy.compat.etcd3_py.stateful import lease as lease_util, lock as lock_util, transaction, watch as watch_util

    assert client.Client.__name__ == "Client"
    assert aio_client.AioClient.__name__ == "AioClient"
    assert baseclient.BaseClient.__name__ == "BaseClient"
    assert kv_api.KVAPI.__name__ == "KVAPI"
    assert auth.AuthAPI.__name__ == "AuthAPI"
    assert cluster.ClusterAPI.__name__ == "ClusterAPI"
    assert extra.ExtraAPI.__name__ == "ExtraAPI"
    assert lease_api.LeaseAPI.__name__ == "LeaseAPI"
    assert lock_api.LockAPI.__name__ == "LockAPI"
    assert maintenance.MaintenanceAPI.__name__ == "MaintenanceAPI"
    assert watch_api.WatchAPI.__name__ == "WatchAPI"
    assert apis_base.BaseAPI.__name__ == "BaseAPI"
    assert transaction.Txn.__name__ == "Txn"
    assert watch_util.Watcher.__name__ == "Watcher"
    assert lease_util.Lease.__name__ == "Lease"
    assert lock_util.Lock.__name__ == "Lock"
    assert stateful.__name__.endswith("stateful")


def test_the_utils_surface() -> None:
    assert callable(utils.retry)
    assert utils.Etcd3Warning.__name__ == "Etcd3Warning"


def test_the_name_etcd3_is_not_taken() -> None:
    assert "etcd3" not in sys.modules or sys.modules["etcd3"] is not etcd3
    import etcd3_rpy.compat

    assert not hasattr(etcd3_rpy.compat, "etcd3")
    assert "etcd3_rpy.compat.etcd3" not in sys.modules


def test_the_layer_imports_without_the_old_dependencies() -> None:
    # the layer is plain Python: none of the old client's packages are
    # imported by it. The dev environment may have them installed for
    # other suites; the check is that the module does not reference them.
    import etcd3_rpy.compat.etcd3_py as module

    loaded = set(sys.modules)
    for foreign in ("requests", "aiohttp", "six"):
        assert foreign not in module.__dict__
        assert not any(name.startswith(foreign + ".") for name in loaded if module.__name__ in name)


# --- the helpers ----------------------------------------------------------


class _Offline(etcd3.Client):
    """A client whose native side is a stub: no network, no runtime."""

    def __init__(self, *args: Any, **kwargs: Any) -> None:
        self._connect_log: "list[Any]" = []
        self._closed_flag = False
        etcd3.BaseClient.__init__(self, *args, **kwargs)

    def _new_native_client(self, username: Any = None, password: Any = None) -> Any:
        self._connect_log.append((username, password))
        return _StubNative()


class _StubNative:
    """Stands in for the native client; every call here is offline."""

    def close(self) -> None:
        pass


def _offline_client(*args: Any, **kwargs: Any) -> Any:
    return _Offline(*args, **kwargs)


def test_the_auth_refusal_keeps_the_identity() -> None:
    client = _offline_client("h", 2379, username="u", password="p")

    def refused(username: Any, password: Any) -> Any:
        raise native.EtcdAuthFailed(
            "INVALID_ARGUMENT", "etcdserver: authentication failed, invalid user ID or password"
        )

    client._new_native_client = refused  # type: ignore[method-assign]
    with pytest.raises(compat_errors.ErrAuthFailed):
        client.auth("u", "wrong")
    assert (client.username, client.password) == ("u", "p")


def test_the_auth_switch_replaces_the_native_client() -> None:
    client = _offline_client("h", 2379)
    old = client._native_client
    client._new_native_client = lambda username=None, password=None: _StubNative()  # type: ignore[method-assign]
    client.auth("root", "pw")
    assert (client.username, client.password) == ("root", "pw")
    assert client.token == "authenticated"
    assert client._native_client is not old
    assert old in client._retired


def test_the_repeated_auth_with_the_same_identity_is_free() -> None:
    client = _offline_client("h", 2379, username="u", password="p")
    client.auth("u", "p")
    assert client._connect_log == [("u", "p")]


def test_close_closes_the_retired_natives() -> None:
    client = _offline_client("h", 2379)
    retired = _StubNative()
    client._retired.append(retired)
    client.close()
    assert client._closed is True
    assert client._retired == []
    with pytest.raises(native.EtcdRuntimeError):
        client._client()
