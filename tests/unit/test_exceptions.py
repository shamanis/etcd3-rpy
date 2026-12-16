"""Unit tests for the exception hierarchy: no etcd, no bridge needed."""

import pytest

from etcd3_rpy.exceptions import (
    EtcdAuthFailed,
    EtcdError,
    EtcdInvalidArgument,
    EtcdLeaseExpired,
    EtcdRequestError,
    EtcdRuntimeError,
    EtcdServerError,
    EtcdStatusError,
    EtcdUnavailable,
)


def test_every_class_derives_from_etcd_error() -> None:
    for cls in (
        EtcdUnavailable,
        EtcdStatusError,
        EtcdAuthFailed,
        EtcdRequestError,
        EtcdLeaseExpired,
        EtcdServerError,
        EtcdInvalidArgument,
        EtcdRuntimeError,
    ):
        assert issubclass(cls, EtcdError), cls


def test_argument_and_runtime_errors_are_builtin_kinds() -> None:
    # Bad arguments are ValueErrors: existing handlers keep working.
    assert issubclass(EtcdInvalidArgument, ValueError)
    # The library's own state is a RuntimeError, like torch's contract.
    assert issubclass(EtcdRuntimeError, RuntimeError)


def test_status_classes_share_the_status_parent() -> None:
    for cls in (EtcdAuthFailed, EtcdRequestError, EtcdServerError):
        assert issubclass(cls, EtcdStatusError), cls
    assert not issubclass(EtcdUnavailable, EtcdStatusError)


@pytest.mark.parametrize(
    ("cls", "code", "message"),
    [
        (EtcdAuthFailed, "UNAUTHENTICATED", "etcdserver: auth failed"),
        (EtcdRequestError, "INVALID_ARGUMENT", "etcdserver: key not found"),
        (EtcdServerError, "INTERNAL", "raft: lost leader"),
    ],
)
def test_status_errors_carry_code_and_message(cls, code, message) -> None:
    err = cls(code, message)
    assert err.code == code
    assert err.message == message
    assert code in str(err) and message in str(err)


def test_non_status_errors_take_a_message() -> None:
    assert str(EtcdUnavailable("connection refused")) == "connection refused"
    assert str(EtcdInvalidArgument("empty key")) == "empty key"
    assert "fork" in str(EtcdRuntimeError("cannot be used in a forked child"))


def test_a_gone_lease_is_a_request_error_with_not_found() -> None:
    # Subclass: handlers of status errors keep catching it...
    assert issubclass(EtcdLeaseExpired, EtcdRequestError)
    # ...but it is not a network failure.
    assert not issubclass(EtcdLeaseExpired, EtcdUnavailable)
    err = EtcdLeaseExpired("NOT_FOUND", "etcdserver: requested lease not found")
    assert err.code == "NOT_FOUND"
    assert "lease" in err.message


def test_categories_are_caught_separately() -> None:
    # Each error is caught by exactly one handler: an auth handler does not
    # swallow a network error and vice versa. `EtcdLeaseExpired` is a
    # request error — caught there, not by the network handler.
    errors = [
        EtcdUnavailable("down"),
        EtcdRequestError("INVALID_ARGUMENT", "x"),
        EtcdLeaseExpired("NOT_FOUND", "lease not found"),
        EtcdAuthFailed("UNAUTHENTICATED", "y"),
        EtcdInvalidArgument("bad"),
        EtcdRuntimeError("state"),
    ]
    caught = []
    for err in errors:
        try:
            raise err
        except EtcdAuthFailed:
            caught.append("auth")
        except EtcdUnavailable:
            caught.append("unavailable")
        except EtcdInvalidArgument:
            caught.append("argument")
        except EtcdRuntimeError:
            caught.append("runtime")
        except EtcdRequestError:
            caught.append("request")
    assert caught == [
        "unavailable",
        "request",
        "request",
        "auth",
        "argument",
        "runtime",
    ]
