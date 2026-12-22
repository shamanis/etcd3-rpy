"""The timeout and the error translation of the python-etcd3
compatibility: the client deadline on an unanswering etcd, the patience
without one, the dead port answered by every operation the same way,
the FAILED_PRECONDITION translation, the closed client and the TLS
arguments — against a real etcd."""

import queue
import threading
import time
from urllib.parse import urlsplit
from uuid import uuid4

import pytest

from etcd3_rpy import EtcdRuntimeError
from etcd3_rpy.compat import python_etcd3 as compat

pytestmark = pytest.mark.integration


def a_prefix() -> str:
    return f"/compat-errors/{uuid4().hex}/"


def compat_client(etcd_url: str, **kwargs):
    parsed = urlsplit(etcd_url)
    return compat.client(host=parsed.hostname, port=parsed.port, **kwargs)


def _paused_container(container):
    """Pause the etcd container of a testcontainers handle, through the
    docker engine: the socket stays open and answers nothing."""
    import docker as docker_sdk

    engine = docker_sdk.from_env()
    identifier = getattr(container, "_id", None) or container.get_wrapped_container().id
    raw = engine.containers.get(identifier)
    raw.pause()
    return raw


# -- the client timeout --------------------------------------------------


def test_the_timeout_ends_the_wait(own_etcd_url) -> None:
    container, url = own_etcd_url
    raw = _paused_container(container)
    try:
        etcd = compat_client(url, timeout=0.5)
        started = time.monotonic()
        with pytest.raises(compat.ConnectionTimeoutError):
            etcd.status()
        elapsed = time.monotonic() - started
        assert 0.4 < elapsed < 3
    finally:
        raw.unpause()


def test_without_a_timeout_the_operation_waits_it_out(own_etcd_url) -> None:
    container, url = own_etcd_url
    raw = _paused_container(container)
    outcomes: "queue.Queue[str]" = queue.Queue()

    def run() -> None:
        etcd = compat_client(url)
        try:
            etcd.status()
            outcomes.put("ok")
        except Exception as exc:  # noqa: BLE001 - the test inspects it
            outcomes.put(repr(exc))

    worker = threading.Thread(target=run, daemon=True)
    worker.start()
    try:
        time.sleep(1)
        assert outcomes.empty(), "the operation did not wait for etcd"
    finally:
        raw.unpause()
    worker.join(60)
    assert not worker.is_alive(), "the operation never finished"
    assert outcomes.get(timeout=5) == "ok"


# -- the dead port -------------------------------------------------------


def test_every_operation_on_a_dead_port_fails_the_same_way() -> None:
    etcd = compat.client(host="127.0.0.1", port=1)
    prefix = a_prefix()
    calls = [
        lambda: etcd.get(f"{prefix}x"),
        lambda: etcd.put(f"{prefix}x", "v"),
        lambda: etcd.delete(f"{prefix}x"),
        lambda: etcd.status(),
        lambda: list(etcd.members),
        lambda: etcd.lease(10),
        lambda: etcd.lock("somename").acquire(timeout=1),
    ]
    for call in calls:
        with pytest.raises(compat.ConnectionFailedError):
            call()

    with pytest.raises(compat.ConnectionFailedError):
        etcd.watch(f"{prefix}x")
    with pytest.raises(compat.ConnectionFailedError):
        etcd.add_watch_callback(f"{prefix}x", lambda response: None)


def test_a_dead_port_watch_fails_at_creation() -> None:
    etcd = compat.client(host="127.0.0.1", port=1)
    with pytest.raises(compat.ConnectionFailedError):
        etcd.watch("/compat-errors/dead")


# -- the translation of statuses -----------------------------------------


def test_failed_precondition_is_translated(etcd_url: str) -> None:
    # The session etcd has authentication disabled: credentials are
    # refused with FAILED_PRECONDITION, at client creation.
    with pytest.raises(compat.PreconditionFailedError) as caught:
        compat_client(etcd_url, user="root", password="secret")
    assert caught.value.code == "FAILED_PRECONDITION"
    assert caught.value.message


def test_operations_after_close_are_runtime_errors(etcd_url: str) -> None:
    etcd = compat_client(etcd_url)
    etcd.close()
    with pytest.raises(EtcdRuntimeError):
        etcd.get(f"{a_prefix()}after-close")


# -- the TLS arguments ---------------------------------------------------


def test_tls_arguments_secure_the_channel(tls_etcd_url: str, tls_pki) -> None:
    parsed = urlsplit(tls_etcd_url)
    etcd = compat.client(
        host=parsed.hostname,
        port=parsed.port,
        ca_cert=str(tls_pki.ca),
    )
    assert etcd.uses_secure_channel is True
    key = f"{a_prefix()}tls"
    try:
        etcd.put(key, "secret")
        assert etcd.get(key)[0] == b"secret"
    finally:
        etcd.close()


def test_a_certificate_pair_without_ca_cert_uses_the_system_roots(
    tls_etcd_url: str, tls_pki
) -> None:
    parsed = urlsplit(tls_etcd_url)
    etcd = compat.client(
        host=parsed.hostname,
        port=parsed.port,
        ca_cert=str(tls_pki.ca),
        cert_cert=str(tls_pki.clients["app"][0]),
        cert_key=str(tls_pki.clients["app"][1]),
    )
    try:
        assert etcd.uses_secure_channel is True
        assert etcd.status().version.startswith("3.")
    finally:
        etcd.close()
