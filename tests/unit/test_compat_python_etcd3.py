"""The pure-Python part of the python-etcd3 compatibility layer.

Everything that needs no etcd: the exception hierarchy and its
translation, the helpers, the transaction builders, the client
argument checks and the conformance of the public surface with the
recorded python-etcd3 0.12.0 names. Creating a real client is left to
the integration suite — a native connect starts the sync runtime, and
the unit suite must stay runtime-free (see ``test_configure``).
"""

import inspect
import sys
import types

import pytest

import etcd3_rpy
from etcd3_rpy import _native as native
from etcd3_rpy.compat import python_etcd3 as compat
from etcd3_rpy.compat.python_etcd3 import etcdrpc, exceptions, transactions, utils
from etcd3_rpy.exceptions import (
    EtcdAuthFailed,
    EtcdCompacted,
    EtcdError,
    EtcdInvalidArgument,
    EtcdLeaseExpired,
    EtcdRequestError,
    EtcdRuntimeError,
    EtcdServerError,
    EtcdUnavailable,
    EtcdWatchCancelled,
    EtcdWatchInterrupted,
)

# The public methods of upstream Etcd3Client, python-etcd3 0.12.0. The
# surface test compares the class against this recorded list; the names
# this layer leaves out (hash, create_alarm, watcher) are asserted absent.
UPSTREAM_METHODS = {
    "add_member",
    "add_watch_callback",
    "add_watch_prefix_callback",
    "cancel_watch",
    "close",
    "compact",
    "defragment",
    "delete",
    "delete_prefix",
    "disarm_alarm",
    "get",
    "get_all",
    "get_all_response",
    "get_prefix",
    "get_prefix_response",
    "get_range",
    "get_range_response",
    "get_response",
    "lease",
    "list_alarms",
    "lock",
    "put",
    "put_if_not_exists",
    "refresh_lease",
    "remove_member",
    "replace",
    "revoke_lease",
    "snapshot",
    "status",
    "transaction",
    "update_member",
    "watch",
    "watch_once",
    "watch_once_response",
    "watch_prefix",
    "watch_prefix_once",
    "watch_prefix_once_response",
    "watch_prefix_response",
}

UPSTREAM_EXPORTS = {
    "client",
    "Etcd3Client",
    "Transactions",
    "Etcd3Exception",
    "Lease",
    "Lock",
    "Member",
    "etcdrpc",
    "transactions",
    "locks",
    "leases",
    "members",
    "events",
    "exceptions",
    "utils",
    "watch",
}

UPSTREAM_EXCEPTIONS = {
    "Etcd3Exception",
    "WatchTimedOut",
    "InternalServerError",
    "ConnectionFailedError",
    "ConnectionTimeoutError",
    "PreconditionFailedError",
    "RevisionCompactedError",
}


# -- the exception hierarchy -------------------------------------------


@pytest.mark.parametrize(
    "layer_class,native_class",
    [
        (compat.ConnectionFailedError, EtcdUnavailable),
        (compat.ConnectionTimeoutError, EtcdUnavailable),
        (compat.InternalServerError, EtcdServerError),
        (compat.PreconditionFailedError, EtcdRequestError),
        (compat.RevisionCompactedError, EtcdCompacted),
    ],
)
def test_every_layer_exception_is_also_native(
    layer_class: type, native_class: type
) -> None:
    assert issubclass(layer_class, compat.Etcd3Exception)
    assert issubclass(layer_class, EtcdError)
    assert issubclass(layer_class, native_class)


@pytest.mark.parametrize(
    "layer_class,text",
    [
        (compat.ConnectionFailedError, "etcd connection failed"),
        (compat.ConnectionTimeoutError, "etcd connection timeout"),
    ],
)
def test_connection_error_texts(layer_class: type, text: str) -> None:
    assert str(layer_class()) == text


def test_exception_names_match_upstream() -> None:
    for name in UPSTREAM_EXCEPTIONS:
        assert hasattr(exceptions, name), name
    assert issubclass(compat.WatchTimedOut, compat.Etcd3Exception)


# -- the translation of native errors ----------------------------------


@pytest.mark.parametrize(
    "native_error,layer_class",
    [
        (EtcdUnavailable(), compat.ConnectionFailedError),
        (EtcdWatchInterrupted(41, "the stream was cut"), compat.ConnectionFailedError),
        (EtcdCompacted(30, "compacted"), compat.RevisionCompactedError),
        (EtcdServerError("INTERNAL", "boom"), compat.InternalServerError),
        (
            EtcdAuthFailed("FAILED_PRECONDITION", "denied"),
            compat.PreconditionFailedError,
        ),
        (
            EtcdRequestError("FAILED_PRECONDITION", "denied"),
            compat.PreconditionFailedError,
        ),
    ],
)
def test_native_errors_are_translated(
    native_error: EtcdError, layer_class: type
) -> None:
    with pytest.raises(layer_class) as caught:
        exceptions.translate_error(native_error)
    assert caught.value.__cause__ is native_error


@pytest.mark.parametrize(
    "native_error",
    [
        EtcdRequestError("OUT_OF_RANGE", "boom"),
        EtcdLeaseExpired("NOT_FOUND", "gone"),
        EtcdInvalidArgument(),
        EtcdRuntimeError("closed"),
        EtcdWatchCancelled("cancelled"),
        EtcdServerError("UNKNOWN", "boom"),
        EtcdAuthFailed("PERMISSION_DENIED", "denied"),
    ],
)
def test_other_errors_pass_through(native_error: EtcdError) -> None:
    with pytest.raises(type(native_error)) as caught:
        exceptions.translate_error(native_error)
    assert caught.value is native_error


def test_interrupted_watch_keeps_the_resume_revision() -> None:
    with pytest.raises(compat.ConnectionFailedError) as caught:
        exceptions.translate_error(EtcdWatchInterrupted(41, "cut"))
    assert caught.value.resume_revision == 41


def test_compacted_error_keeps_the_boundary_twice_named() -> None:
    with pytest.raises(compat.RevisionCompactedError) as caught:
        exceptions.translate_error(EtcdCompacted(30, "compacted"))
    assert caught.value.compacted_revision == 30
    assert caught.value.compact_revision == 30


def test_translation_is_not_applied_twice() -> None:
    once = compat.ConnectionFailedError()
    with pytest.raises(compat.ConnectionFailedError) as caught:
        exceptions.translate_error(once)
    assert caught.value is once


def test_precondition_translation_carries_code_and_message() -> None:
    with pytest.raises(compat.PreconditionFailedError) as caught:
        exceptions.translate_error(
            EtcdRequestError("FAILED_PRECONDITION", "etcdserver: lease already exists")
        )
    assert caught.value.code == "FAILED_PRECONDITION"
    assert caught.value.message == "etcdserver: lease already exists"


# -- helpers -----------------------------------------------------------


def test_to_bytes_encodes_str_and_passes_bytes() -> None:
    assert utils.to_bytes("hello") == b"hello"
    assert utils.to_bytes(b"hello") == b"hello"
    with pytest.raises(TypeError):
        utils.to_bytes(5)


def test_increment_last_byte() -> None:
    assert utils.increment_last_byte(b"abc") == b"abd"
    with pytest.raises(ValueError):
        utils.increment_last_byte(b"\xff")


def test_lease_to_id() -> None:
    class WithId:
        id = 7

    assert utils.lease_to_id(WithId()) == 7
    assert utils.lease_to_id(9) == 9
    assert utils.lease_to_id("7") == 7
    assert utils.lease_to_id(None) == 0


def test_response_to_event_iterator_flattens() -> None:
    responses = [
        types.SimpleNamespace(events=[1, 2]),
        types.SimpleNamespace(events=[3]),
    ]
    assert list(utils.response_to_event_iterator(responses)) == [1, 2, 3]


# -- the etcdrpc constants ---------------------------------------------


def test_etcdrpc_numbers_match_upstream() -> None:
    assert (etcdrpc.Compare.EQUAL, etcdrpc.Compare.GREATER) == (0, 1)
    assert (etcdrpc.Compare.LESS, etcdrpc.Compare.NOT_EQUAL) == (2, 3)
    assert (etcdrpc.Compare.VERSION, etcdrpc.Compare.CREATE) == (0, 1)
    assert (etcdrpc.Compare.MOD, etcdrpc.Compare.VALUE) == (2, 3)
    assert (etcdrpc.RangeRequest.NONE, etcdrpc.RangeRequest.ASCEND) == (0, 1)
    assert etcdrpc.RangeRequest.DESCEND == 2
    assert (etcdrpc.RangeRequest.KEY, etcdrpc.RangeRequest.VERSION) == (0, 1)
    assert (etcdrpc.RangeRequest.CREATE, etcdrpc.RangeRequest.MOD) == (2, 3)
    assert etcdrpc.RangeRequest.VALUE == 4
    assert (etcdrpc.NONE, etcdrpc.NOSPACE, etcdrpc.CORRUPT) == (0, 1, 2)
    assert (etcdrpc.PUT, etcdrpc.DELETE) == (0, 1)
    assert (etcdrpc.NOPUT, etcdrpc.NODELETE) == (0, 1)


# -- the transaction builders ------------------------------------------


_DUNDERS = {"==": "__eq__", "!=": "__ne__", "<": "__lt__", ">": "__gt__"}


@pytest.mark.parametrize(
    "operator,op_name",
    [
        ("==", "EQUAL"),
        ("!=", "NOT_EQUAL"),
        ("<", "LESS"),
        (">", "GREATER"),
    ],
)
def test_value_comparisons_build_native_compares(
    operator: str, op_name: str
) -> None:
    builder = transactions.Value("/doot/key")
    built = getattr(builder, _DUNDERS[operator])(b"doot")
    expected = native.Compare.value(b"/doot/key", op_name, b"doot")
    assert built.build_message() == expected


def test_value_comparison_with_a_range() -> None:
    built = (transactions.Value("/k", range_end="/z") != "x").build_message()
    assert built == native.Compare.value(
        b"/k", "NOT_EQUAL", b"x", range_end=b"/z"
    )


@pytest.mark.parametrize(
    "builder,constructor",
    [
        (transactions.Version, "version"),
        (transactions.Create, "create_revision"),
        (transactions.Mod, "mod_revision"),
    ],
)
def test_numeric_comparisons_build_native_compares(
    builder: type, constructor: str
) -> None:
    for operator, op_name in (
        ("==", "EQUAL"),
        ("<", "LESS"),
        (">", "GREATER"),
        ("!=", "NOT_EQUAL"),
    ):
        built = getattr(builder("/k"), _DUNDERS[operator])(3)
        expected = getattr(native.Compare, constructor)(b"/k", op_name, 3)
        assert built.build_message() == expected


def test_unsupported_operators_raise_type_error() -> None:
    builder = transactions.Value("/k")
    with pytest.raises(TypeError):
        builder <= 1  # type: ignore[operator]
    with pytest.raises(TypeError):
        builder >= 1  # type: ignore[operator]


def test_comparison_without_operator_raises_value_error() -> None:
    with pytest.raises(
        ValueError, match="op must be one of =, !=, < or >"
    ):
        transactions.Value("/k").build_message()


def test_operation_objects_carry_their_fields() -> None:
    put = transactions.Put("/k", "v", lease=5, prev_kv=True)
    assert (put.key, put.value, put.lease, put.prev_kv) == ("/k", "v", 5, True)
    assert transactions.Get("/k", range_end="/z").range_end == "/z"
    assert transactions.Delete("/k", prev_kv=True).prev_kv is True
    txn = transactions.Txn([])
    assert txn.compare == [] and txn.success is None and txn.failure is None


def test_unknown_request_class_is_reported_by_name() -> None:
    bare = compat.Etcd3Client.__new__(compat.Etcd3Client)
    with pytest.raises(Exception, match="^Unknown request class"):
        bare._ops_to_requests(["nope"])  # type: ignore[list-item]


# -- client argument checks, before any connection ---------------------


@pytest.mark.parametrize(
    "kwargs",
    [{"user": "root"}, {"password": "secret"}],
)
def test_half_credentials_are_rejected(kwargs: dict) -> None:
    with pytest.raises(
        Exception,
        match="if using authentication credentials both user and password",
    ):
        compat.client(**kwargs)


@pytest.mark.parametrize(
    "kwargs",
    [
        {"ca_cert": "/tmp/ca.pem", "cert_cert": "/tmp/cert.pem"},
        {"ca_cert": "/tmp/ca.pem", "cert_key": "/tmp/key.pem"},
        {"cert_cert": "/tmp/cert.pem"},
        {"cert_key": "/tmp/key.pem"},
    ],
)
def test_partial_certificate_pair_is_rejected(kwargs: dict) -> None:
    with pytest.raises(
        ValueError,
        match="cert_cert and cert_key must both be specified",
    ):
        compat.client(**kwargs)


# -- the public surface -------------------------------------------------


def test_client_surface_matches_upstream() -> None:
    present = set(dir(compat.Etcd3Client))
    # The methods and the members property are class level; the
    # transactions mapping and uses_secure_channel are instance
    # attributes, checked in the constructor source.
    assert present >= UPSTREAM_METHODS | {"members"}
    init_source = inspect.getsource(compat.Etcd3Client.__init__)
    for attribute in ("transactions", "uses_secure_channel"):
        assert "self.{}".format(attribute) in init_source, attribute
    for absent in ("hash", "create_alarm", "watcher"):
        assert absent not in present


def test_package_exports_match_upstream() -> None:
    for name in UPSTREAM_EXPORTS:
        assert hasattr(compat, name), name
    assert hasattr(compat, "WatchResponse")
    assert callable(compat.client)


def test_event_classes_expose_their_fields() -> None:
    assert issubclass(compat.PutEvent, compat.Event)
    assert issubclass(compat.DeleteEvent, compat.Event)
    assert callable(compat.events.new_event)


def test_the_short_import_name_is_not_taken() -> None:
    # The `compat` import at the top of this module already imported the
    # layer under its own name.
    assert not hasattr(etcd3_rpy.compat, "etcd3")
    assert "etcd3" not in sys.modules


def test_the_signature_of_the_client_factory() -> None:
    parameters = inspect.signature(compat.client).parameters
    assert list(parameters) == [
        "host",
        "port",
        "ca_cert",
        "cert_key",
        "cert_cert",
        "timeout",
        "user",
        "password",
        "grpc_options",
    ]
