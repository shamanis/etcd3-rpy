"""The TLS surface of `connect`: both clients take the same four keyword
arguments, there is no way to turn the verification off, and every
argument mistake is an `EtcdInvalidArgument` raised from `connect` itself
— before any runtime is touched, hence no test here awaits anything."""

import inspect

import pytest

import etcd3_rpy
from etcd3_rpy import EtcdInvalidArgument

TLS_ARGUMENTS = ["ca_cert", "cert", "key", "server_name"]


def _public_names(cls: type) -> set[str]:
    return {name for name, _ in inspect.getmembers(cls) if not name.startswith("_")}


def test_no_insecure_names_in_the_public_api() -> None:
    classes = (
        etcd3_rpy.AsyncClient,
        etcd3_rpy.Client,
        etcd3_rpy.AsyncAuth,
        etcd3_rpy.Auth,
        etcd3_rpy.AsyncKv,
        etcd3_rpy.Kv,
        etcd3_rpy.AsyncWatch,
        etcd3_rpy.Watch,
        etcd3_rpy.AsyncLease,
        etcd3_rpy.Lease,
    )
    for cls in classes:
        for name in _public_names(cls):
            assert "insecure" not in name.lower(), (cls, name)
            assert "skip" not in name.lower(), (cls, name)


def test_cert_and_key_go_together() -> None:
    # A dead address: the argument check runs before any network attempt,
    # so an EtcdInvalidArgument proves the order (never EtcdUnavailable).
    with pytest.raises(EtcdInvalidArgument) as excinfo:
        etcd3_rpy.AsyncClient.connect(["https://127.0.0.1:1"], cert="client.pem")
    assert "`key`" in str(excinfo.value)
    with pytest.raises(EtcdInvalidArgument) as excinfo:
        etcd3_rpy.AsyncClient.connect(["https://127.0.0.1:1"], key="client-key.pem")
    assert "`cert`" in str(excinfo.value)
    with pytest.raises(EtcdInvalidArgument):
        etcd3_rpy.Client.connect(["https://127.0.0.1:1"], cert="client.pem")
    with pytest.raises(EtcdInvalidArgument):
        etcd3_rpy.Client.connect(["https://127.0.0.1:1"], key="client-key.pem")


def test_a_missing_ca_file_is_named_in_the_error() -> None:
    missing = "/nonexistent/etcd3-rpy-ca.pem"
    with pytest.raises(EtcdInvalidArgument) as excinfo:
        etcd3_rpy.AsyncClient.connect(["https://127.0.0.1:1"], ca_cert=missing)
    assert missing in str(excinfo.value)
    with pytest.raises(EtcdInvalidArgument) as excinfo:
        etcd3_rpy.Client.connect(["https://127.0.0.1:1"], ca_cert=missing)
    assert missing in str(excinfo.value)


def test_the_scheme_is_never_derived_from_the_arguments() -> None:
    for endpoints in (["127.0.0.1:1"], ["http://127.0.0.1:1"]):
        with pytest.raises(EtcdInvalidArgument) as excinfo:
            etcd3_rpy.AsyncClient.connect(endpoints, ca_cert="ca.pem")
        assert "https://" in str(excinfo.value)
        with pytest.raises(EtcdInvalidArgument):
            etcd3_rpy.Client.connect(endpoints, ca_cert="ca.pem")
    # https:// never shares the list with a plaintext endpoint.
    with pytest.raises(EtcdInvalidArgument) as excinfo:
        etcd3_rpy.AsyncClient.connect(
            ["https://127.0.0.1:1", "http://127.0.0.1:2"], ca_cert="ca.pem"
        )
    assert "must not be mixed" in str(excinfo.value)
    with pytest.raises(EtcdInvalidArgument):
        etcd3_rpy.Client.connect(["https://127.0.0.1:1", "127.0.0.1:2"])


def test_an_empty_server_name_is_rejected() -> None:
    with pytest.raises(EtcdInvalidArgument):
        etcd3_rpy.AsyncClient.connect(["https://127.0.0.1:1"], server_name="")
    with pytest.raises(EtcdInvalidArgument):
        etcd3_rpy.Client.connect(["https://127.0.0.1:1"], server_name="")
