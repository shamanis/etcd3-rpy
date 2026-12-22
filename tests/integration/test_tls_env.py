"""Smoke tests of the TLS test environment itself: the fixtures and the
PKI must work before any library test relies on them.

Everything here talks to etcd over plain `socket`/`ssl`/`urllib` — the
tests must not depend on the library they are going to verify.
"""

import socket
import ssl
import urllib.error
import urllib.request
from collections.abc import Iterator
from contextlib import contextmanager

import pytest

pytestmark = pytest.mark.integration


@contextmanager
def _socket(host: str, port: str) -> Iterator[socket.socket]:
    connection = socket.create_connection((host, int(port)), timeout=5)
    try:
        yield connection
    finally:
        connection.close()


def _tls_socket(host: str, port: str, context: ssl.SSLContext, server_name: str) -> ssl.SSLSocket:
    with _socket(host, port) as raw:
        return context.wrap_socket(raw, server_hostname=server_name)


def _open(url: str, context: ssl.SSLContext) -> bytes:
    with urllib.request.urlopen(f"{url}/health", timeout=5, context=context) as response:
        return response.read()


def _open_verification_fails(url: str, context: ssl.SSLContext) -> None:
    """`urllib` wraps the ssl verification failure into `URLError`."""
    with pytest.raises(urllib.error.URLError) as excinfo:
        _open(url, context)
    assert isinstance(excinfo.value.reason, ssl.SSLCertVerificationError), excinfo.value.reason


def test_tls_etcd_answers_with_the_test_ca(tls_etcd_url: str, tls_pki) -> None:
    assert b"true" in _open(tls_etcd_url, ssl.create_default_context(cafile=str(tls_pki.ca)))


def test_tls_etcd_rejects_the_default_verification(tls_etcd_url: str) -> None:
    # The system trust store does not know the private test CA.
    _open_verification_fails(tls_etcd_url, ssl.create_default_context())


def test_tls_etcd_rejects_an_unknown_ca(tls_etcd_url: str, tls_pki) -> None:
    _open_verification_fails(tls_etcd_url, ssl.create_default_context(cafile=str(tls_pki.other_ca)))


def test_tls_etcd_rejects_the_wrong_name(tls_etcd_url: str, tls_pki) -> None:
    """The ssl module verifies the name it is given, not the one it dials:
    the connection reaches etcd, and the handshake fails on `wrong.invalid`
    — the name no certificate of the test PKI carries."""
    host, port = tls_etcd_url.removeprefix("https://").split(":")
    context = ssl.create_default_context(cafile=str(tls_pki.ca))
    with pytest.raises(ssl.SSLCertVerificationError):
        _tls_socket(host, port, context, server_name="wrong.invalid")


def test_mtls_etcd_requires_a_client_certificate(mtls_etcd_url: str, tls_pki) -> None:
    """Without a client certificate the connection is refused on first use
    (the TLS 1.3 alert arrives after the handshake); with one the server
    answers."""
    host, port = mtls_etcd_url.removeprefix("https://").split(":")
    no_certificate = ssl.create_default_context(cafile=str(tls_pki.ca))
    # The name the ssl module verifies is the name the URL dials: it is
    # the one the server certificate's SAN covers in every environment.
    sock = _tls_socket(host, port, no_certificate, server_name=host)
    try:
        with pytest.raises((ssl.SSLError, ConnectionError)):
            sock.sendall(b"GET /health HTTP/1.1\r\nHost: probe\r\nConnection: close\r\n\r\n")
            sock.recv(1024)
    finally:
        sock.close()
    context = ssl.create_default_context(cafile=str(tls_pki.ca))
    certificate, key = tls_pki.clients["root"]
    context.load_cert_chain(str(certificate), str(key))
    assert b"true" in _open(mtls_etcd_url, context)
