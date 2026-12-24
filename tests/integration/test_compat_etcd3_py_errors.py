"""The errors, the timeout and the TLS of the etcd3-py layer."""

import time
from typing import Any, Iterator

import pytest

from etcd3_rpy.compat import etcd3_py as etcd3
from etcd3_rpy.compat.etcd3_py import errors as compat_errors
from etcd3_rpy.compat.etcd3_py.errors import ConnectionFailedError, ConnectionTimeoutError
from etcd3_rpy.exceptions import EtcdAuthFailed, EtcdRequestError, EtcdRuntimeError, EtcdUnavailable

pytestmark = pytest.mark.integration


def _host_port(url: str) -> "tuple[str, int]":
    host, port = url.split("//", 1)[1].split(":")
    return host, int(port)


@pytest.fixture(scope="module")
def client(etcd_url: str) -> Iterator[etcd3.Client]:
    host, port = _host_port(etcd_url)
    instance = etcd3.Client(host, int(port))
    try:
        yield instance
    finally:
        instance.close()


def _stop_the_container(fixture_url: str) -> Any:
    import docker

    identifier = None
    for container in docker.from_env().containers.list():
        for port in container.attrs.get("NetworkSettings", {}).get("Ports", {}) or {}:
            bindings = container.attrs["NetworkSettings"]["Ports"][port]
            if bindings and bindings[0]["HostPort"] == fixture_url.rsplit(":", 1)[1]:
                identifier = container
                break
    assert identifier is not None, "the etcd container of the fixture was not found"
    identifier.stop(timeout=5)
    return identifier


def test_the_dead_port_raises_connection_failed(etcd_url: str) -> None:
    host, port = _host_port(etcd_url)
    dead = etcd3.Client(host, 1)
    with pytest.raises(ConnectionFailedError) as excinfo:
        dead.status()
    assert str(excinfo.value) == "etcd connection failed"
    with pytest.raises(ConnectionFailedError):
        dead.put("x", "y")
    with pytest.raises(ConnectionFailedError):
        dead.member_list()


def test_the_lazy_connect_without_credentials(etcd_url: str) -> None:
    host, port = _host_port(etcd_url)
    lazy = etcd3.Client(host, 1)
    assert lazy.baseurl == "http://%s:1" % host
    with pytest.raises(ConnectionFailedError):
        lazy.range("x")
    with pytest.raises(ConnectionFailedError):
        etcd3.Client(host, 1, username="u", password="p").status()


def test_the_credentials_are_checked_at_construction(auth_etcd_url: str) -> None:
    host, port = _host_port(auth_etcd_url)
    with pytest.raises(compat_errors.ErrAuthFailed):
        etcd3.Client(host, port, username="root", password="wrong", timeout=10)
    with pytest.raises(compat_errors.ErrAuthFailed):
        etcd3.Client(host, port, username="ghost", password="x", timeout=10)
    good = etcd3.Client(host, port, username="root", password="rootpw", timeout=10)
    try:
        assert good.token == "authenticated"
        good.put("auth-conn", "v")
    finally:
        good.close()


def test_the_auth_switch_forms(auth_urls: "list[str]") -> None:
    host, port = _host_port(auth_urls[0])
    client = etcd3.Client(host, port, username="root", password="rootpw", timeout=10)
    try:
        client.auth()
        assert client.username == "root"
        client.auth("root", "rootpw")  # the same identity: nothing happens
        with pytest.raises(compat_errors.ErrAuthFailed):
            client.auth("ghost", "x")
        assert client.username == "root"
        client.put("w/auth-switch", "ok")
        # an open watcher keeps running across the identity switch
        seen: "list[Any]" = []
        watcher = client.Watcher(key="w/auth-switch-w")
        watcher.onEvent(lambda e: seen.append(e))
        watcher.runDaemon()
        time.sleep(0.3)
        client.auth("alice", "alicepw")
        client.put("w/auth-switch-w", "after-switch")
        deadline = time.monotonic() + 10
        while time.monotonic() < deadline and not seen:
            time.sleep(0.2)
        watcher.stop()
        assert [e.value for e in seen] == [b"after-switch"]
    finally:
        client.close()


def test_the_auth_disable_keeps_the_identity(auth_urls: "list[str]") -> None:
    host, port = _host_port(auth_urls[0])
    client = etcd3.Client(host, port, username="root", password="rootpw", timeout=10)
    try:
        client.auth_disable()
        assert client.token is None
        client.put("auth-disabled", "works")  # no re-authentication needed
        client.auth_enable()
    finally:
        client.close()


def test_the_translated_statuses(client: etcd3.Client) -> None:
    client.put("tr/a", "1")
    client.put("tr/b", "2")
    client.compact(client.status().header.revision)
    with pytest.raises(compat_errors.ErrCompacted) as compacted:
        client.range("nothing", revision=1)
    assert isinstance(compacted.value, EtcdRequestError)
    assert compacted.value.__cause__ is not None
    with pytest.raises(compat_errors.ErrKeyNotFound):
        client.put("tx-missing", "", ignore_value=True)


def _ensure_auth_enabled(auth_urls: "list[str]") -> None:
    """Another scenario of this suite may have disabled the auth."""
    host, port = _host_port(auth_urls[0])
    root = etcd3.Client(host, port, username="root", password="rootpw", timeout=10)
    try:
        root.auth_enable()
    finally:
        root.close()


def test_the_maintenance_denial_of_a_plain_user(auth_urls: "list[str]") -> None:
    _ensure_auth_enabled(auth_urls)
    host, port = _host_port(auth_urls[0])
    limited = etcd3.Client(host, port, username="bob", password="bobpw", timeout=10)
    try:
        from etcd3_rpy.compat.etcd3_py.errors.go_etcd_rpctypes_error import (
            ErrPermissionDenied,
            ErrUnknownError,
        )

        # 3.5 reports the refusal as UNKNOWN "auth: permission denied" and
        # the shim table wraps it in ErrUnknownError; 3.6+ answer with a
        # plain PERMISSION_DENIED, which raises ErrPermissionDenied — the
        # class upstream etcd3-py raises for that message. Either way the
        # client sees an EtcdAuthFailed.
        with pytest.raises((ErrUnknownError, ErrPermissionDenied)) as excinfo:
            limited.defragment()
        assert "permission denied" in excinfo.value.error
        assert isinstance(excinfo.value, EtcdAuthFailed)
    finally:
        limited.close()


def test_the_operations_after_close(etcd_url: str) -> None:
    host, port = _host_port(etcd_url)
    closed = etcd3.Client(host, int(port))
    closed.close()
    with pytest.raises(EtcdRuntimeError):
        closed.status()
    closed.close()  # closing twice is safe


def test_the_timeout_bounds_the_wait(etcd_url: str) -> None:
    import docker

    host, port = _host_port(etcd_url)
    finder = None
    for container in docker.from_env().containers.list():
        ports = container.attrs.get("NetworkSettings", {}).get("Ports", {}) or {}
        for names in ports.values():
            for binding in names or []:
                if binding["HostPort"] == str(port):
                    finder = container
    assert finder is not None
    bounded = etcd3.Client(host, int(port), timeout=0.5)
    finder.pause()
    try:
        started = time.monotonic()
        with pytest.raises(ConnectionTimeoutError) as excinfo:
            bounded.put("w/timeout", "v")
        assert time.monotonic() - started == pytest.approx(0.5, abs=0.4)
        assert str(excinfo.value) == "etcd connection timeout"
        assert isinstance(excinfo.value, EtcdUnavailable)
    finally:
        finder.unpause()
    bounded.put("w/timeout", "v")  # the unpaused server answers again
    bounded.close()


def test_without_the_timeout_the_operation_survives_the_pause(etcd_url: str) -> None:
    import docker
    import threading

    host, port = _host_port(etcd_url)
    finder = None
    for container in docker.from_env().containers.list():
        ports = container.attrs.get("NetworkSettings", {}).get("Ports", {}) or {}
        for names in ports.values():
            for binding in names or []:
                if binding["HostPort"] == str(port):
                    finder = container
    assert finder is not None
    client = etcd3.Client(host, int(port))
    outcome: "dict[str, str]" = {}

    def slow_put() -> None:
        try:
            client.put("w/timeout-none", "v")
            outcome["result"] = "ok"
        except Exception as exc:  # noqa: BLE001 - reported below
            outcome["result"] = repr(exc)

    finder.pause()
    worker = threading.Thread(target=slow_put, daemon=True)
    worker.start()
    time.sleep(2.0)
    finder.unpause()
    worker.join(timeout=20)
    assert outcome.get("result") == "ok"
    client.close()


def test_the_tls_server_check(tls_etcd_url: str, tls_pki: Any) -> None:
    host, port = _host_port(tls_etcd_url)
    client = etcd3.Client(host, int(port), protocol="https", verify=str(tls_pki.ca), timeout=10)
    try:
        assert client.health() == "true"
        client.put("tls-form", "v")
        assert client.range("tls-form").kvs[0].value == b"v"
    finally:
        client.close()


def test_the_tls_client_certificate(mtls_etcd_url: str, tls_pki: Any) -> None:
    cert, key = tls_pki.clients["alice"]
    host, port = _host_port(mtls_etcd_url)
    client = etcd3.Client(host, int(port), protocol="https", cert=(str(cert), str(key)), verify=str(tls_pki.ca), timeout=10)
    try:
        assert client.protocol == "https"
        client.put("w/tls-mtls", "v")
        assert client.range("w/tls-mtls").kvs[0].value == b"v"
    finally:
        client.close()
