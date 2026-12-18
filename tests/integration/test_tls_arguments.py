"""Every TLS setup mistake is an `EtcdInvalidArgument` raised from
`connect` itself — synchronously, naming the path or the argument, before
any network attempt. The cause texts of a rejected configuration come
from the transport and are translated in the core.

The dead address proves the order: any network attempt on it would end
with `EtcdUnavailable` instead.
"""

import asyncio
import os
import subprocess
import sys

import pytest

from etcd3_rpy import AsyncClient, Client, EtcdAuthFailed, EtcdInvalidArgument

pytestmark = pytest.mark.integration

DEAD = ["https://127.0.0.1:1"]


def test_a_missing_file_is_named(tmp_path) -> None:
    missing = tmp_path / "nowhere.pem"
    with pytest.raises(EtcdInvalidArgument) as excinfo:
        AsyncClient.connect(DEAD, ca_cert=str(missing))
    assert str(missing) in str(excinfo.value)
    with pytest.raises(EtcdInvalidArgument) as excinfo:
        Client.connect(DEAD, ca_cert=str(missing))
    assert str(missing) in str(excinfo.value)


def test_an_empty_file_is_not_a_pem(tmp_path) -> None:
    empty = tmp_path / "empty.pem"
    empty.touch()
    with pytest.raises(EtcdInvalidArgument):
        AsyncClient.connect(DEAD, ca_cert=str(empty))


def test_a_key_file_is_not_a_ca_certificate(tls_pki, tmp_path) -> None:
    ca_key = tmp_path / "ca-key.pem"
    ca_key.write_bytes(tls_pki.ca_key.read_bytes())
    with pytest.raises(EtcdInvalidArgument):
        AsyncClient.connect(DEAD, ca_cert=str(ca_key))


def test_arbitrary_text_is_not_a_certificate(tmp_path) -> None:
    text = tmp_path / "text.pem"
    text.write_text("hello world")
    with pytest.raises(EtcdInvalidArgument):
        AsyncClient.connect(DEAD, cert=str(text), key=str(text))


def test_a_key_that_does_not_match_the_certificate(tls_pki) -> None:
    root_cert, _ = tls_pki.clients["root"]
    _, alice_key = tls_pki.clients["alice"]

    async def scenario() -> None:
        with pytest.raises(EtcdInvalidArgument) as excinfo:
            await AsyncClient.connect(DEAD, cert=str(root_cert), key=str(alice_key))
        assert "does not match" in str(excinfo.value), excinfo.value

    asyncio.run(scenario())


def test_an_empty_server_name() -> None:
    # The name check runs in `connect` before any file is read.
    with pytest.raises(EtcdInvalidArgument):
        AsyncClient.connect(DEAD, server_name="")


def test_a_server_name_with_a_port_is_rejected_by_the_transport(
    tls_etcd_url: str, tls_pki
) -> None:
    """The name is parsed by the transport inside `connect`; the cause
    comes back translated as the argument it is."""

    async def scenario() -> None:
        host, port = tls_etcd_url.removeprefix("https://").split(":")
        with pytest.raises(EtcdInvalidArgument) as excinfo:
            await AsyncClient.connect(
                [tls_etcd_url], ca_cert=str(tls_pki.ca), server_name=f"{host}:{port}"
            )
        assert "`server_name`" in str(excinfo.value), excinfo.value

    asyncio.run(scenario())


def test_the_scheme_is_never_derived_from_the_arguments(tls_pki) -> None:
    for endpoints in (["127.0.0.1:1"], ["http://127.0.0.1:1"]):
        with pytest.raises(EtcdInvalidArgument) as excinfo:
            AsyncClient.connect(endpoints, ca_cert=str(tls_pki.ca))
        assert "https://" in str(excinfo.value)
        with pytest.raises(EtcdInvalidArgument):
            Client.connect(endpoints, ca_cert=str(tls_pki.ca))


def test_https_never_mixes_with_plaintext(tls_pki) -> None:
    with pytest.raises(EtcdInvalidArgument):
        AsyncClient.connect(
            ["https://127.0.0.1:1", "http://127.0.0.1:2"], ca_cert=str(tls_pki.ca)
        )
    with pytest.raises(EtcdInvalidArgument):
        Client.connect(["https://127.0.0.1:1", "127.0.0.1:2"])


def test_without_system_roots_the_hint_names_the_ca(
    tls_etcd_url: str,
) -> None:
    """A system without a trust store cannot verify anything by default:
    the error points at `ca_cert`. Runs in a subprocess so the emptied
    trust-store environment does not touch other tests."""
    code = (
        "import asyncio\n"
        "from etcd3_rpy import AsyncClient, EtcdInvalidArgument\n"
        "async def main():\n"
        "    try:\n"
        "        await AsyncClient.connect(['https://127.0.0.1:1'])\n"
        "    except EtcdInvalidArgument as exc:\n"
        "        assert 'ca_cert' in str(exc), exc\n"
        "    else:\n"
        "        raise AssertionError('the missing system roots went unnoticed')\n"
        "asyncio.run(main())\n"
    )
    environment = dict(os.environ, SSL_CERT_FILE="/nonexistent", SSL_CERT_DIR="/nonexistent")
    outcome = subprocess.run(
        [sys.executable, "-c", code], capture_output=True, text=True, env=environment, timeout=60
    )
    assert outcome.returncode == 0, outcome.stderr


def test_the_hint_names_both_paths(auth_etcd_url: str) -> None:
    """The 'user name is empty' note of the auth step now tells about the
    certificate way in as well. Runs on the TLS auth etcd, whose gateway
    path was already exercised there; only the note text is new."""

    async def scenario() -> None:
        # tls_auth_etcd_url would do too; the plain auth instance keeps
        # this test about the note, not about the transport.
        client = await AsyncClient.connect([auth_etcd_url])
        try:
            with pytest.raises(EtcdAuthFailed) as excinfo:
                await client.kv.get(b"x")
        finally:
            await client.close()
        notes = "\n".join(getattr(excinfo.value, "__notes__", []))
        assert "user` and `password`" in notes, notes
        assert "client certificate" in notes, notes

    asyncio.run(scenario())
