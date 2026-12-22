"""The https:// transport against a real etcd: the CA and the server
name decide verification, the handshake failures are network errors with
the cause in the message, and the settings are read once in `connect`.

The shared etcd (`tls_etcd_url`) serves TLS with the certificate signed
by the test CA; its SAN covers `host.docker.internal`, `localhost`,
`127.0.0.1` and the host-gateway IP.
"""

import asyncio
import shutil
import socket
from uuid import uuid4

import pytest

from etcd3_rpy import AsyncClient, Client, EtcdUnavailable

pytestmark = pytest.mark.integration


def host_name() -> str:
    """The name the TLS clients dial the server by: `host.docker.internal`
    under Docker Desktop (macOS, the dev container); on a native Linux
    engine (GitHub runners) the published port sits on the runner itself,
    so the clients dial `localhost`."""
    try:
        socket.getaddrinfo("host.docker.internal", None)
    except socket.gaierror:
        return "localhost"
    return "host.docker.internal"


def host_ip() -> str:
    """The address sibling containers are reached by, inside the SAN."""
    try:
        return socket.gethostbyname(host_name())
    except socket.gaierror:
        # A native Linux engine (GitHub runners): the test process and
        # the containers share the default bridge.
        import docker

        network = docker.from_env().networks.get("bridge")
        return str(network.attrs["IPAM"]["Config"][0]["Gateway"])


def split(url: str) -> tuple[str, str]:
    host, port = url.removeprefix("https://").split(":")
    return host, port


def test_own_ca_serves_both_clients(tls_etcd_url: str, tls_pki) -> None:
    async def scenario() -> None:
        async with await AsyncClient.connect(
            [tls_etcd_url], ca_cert=str(tls_pki.ca)
        ) as client:
            key = f"tls/{uuid4().hex}".encode()
            await client.kv.put(key, b"v")
            stored = await client.kv.get(key)
            assert stored is not None and stored.value == b"v"

    asyncio.run(scenario())
    with Client.connect([tls_etcd_url], ca_cert=str(tls_pki.ca)) as client:
        stored = client.kv.get(b"tls/anything")
        assert stored is None  # the read itself proves the channel works


def test_a_foreign_ca_fails_the_handshake(tls_etcd_url: str, tls_pki) -> None:
    async def scenario() -> None:
        client = await AsyncClient.connect([tls_etcd_url], ca_cert=str(tls_pki.other_ca))
        with pytest.raises(EtcdUnavailable) as excinfo:
            await client.kv.get(b"tls/x")
        await client.close()
        assert "UnknownIssuer" in str(excinfo.value), excinfo.value

    asyncio.run(scenario())


def test_without_a_ca_the_system_roots_do_not_know_a_private_etcd(
    tls_etcd_url: str,
) -> None:
    async def scenario() -> None:
        client = await AsyncClient.connect([tls_etcd_url])
        with pytest.raises(EtcdUnavailable) as excinfo:
            await client.kv.get(b"tls/x")
        await client.close()
        assert "UnknownIssuer" in str(excinfo.value), excinfo.value

    asyncio.run(scenario())


def test_a_wrong_server_name_fails_with_the_valid_names(
    tls_etcd_url: str, tls_pki
) -> None:
    async def scenario() -> None:
        client = await AsyncClient.connect(
            [tls_etcd_url], ca_cert=str(tls_pki.ca), server_name="wrong.invalid"
        )
        with pytest.raises(EtcdUnavailable) as excinfo:
            await client.kv.get(b"tls/x")
        await client.close()
        assert "not valid for name" in str(excinfo.value), excinfo.value

    asyncio.run(scenario())


def test_an_ip_address_from_the_san_works(tls_etcd_url: str, tls_pki) -> None:
    async def scenario() -> None:
        address = f"https://{host_ip()}:{split(tls_etcd_url)[1]}"
        async with await AsyncClient.connect([address], ca_cert=str(tls_pki.ca)) as client:
            assert await client.kv.get(b"tls/x") is None

    asyncio.run(scenario())


def test_server_name_overrides_the_ip_address(tls_etcd_url: str, tls_pki) -> None:
    async def scenario() -> None:
        address = f"https://{host_ip()}:{split(tls_etcd_url)[1]}"
        async with await AsyncClient.connect(
            [address], ca_cert=str(tls_pki.ca), server_name="localhost"
        ) as client:
            assert await client.kv.get(b"tls/x") is None

    asyncio.run(scenario())


def test_https_against_a_plaintext_etcd_is_a_network_error(etcd_url: str) -> None:
    async def scenario() -> None:
        # etcd_url serves plaintext; the https:// scheme promises TLS.
        client = await AsyncClient.connect([etcd_url.replace("http://", "https://")])
        with pytest.raises(EtcdUnavailable):
            await client.kv.get(b"tls/x")
        await client.close()

    asyncio.run(scenario())


def test_a_stopped_etcd_is_unavailable(own_tls_etcd_url, tls_pki) -> None:
    async def scenario() -> None:
        container, url = own_tls_etcd_url
        async with await AsyncClient.connect([url], ca_cert=str(tls_pki.ca)) as client:
            assert await client.kv.get(b"tls/x") is None
            container.stop(force=True)
            with pytest.raises(EtcdUnavailable):
                await client.kv.get(b"tls/x")

    asyncio.run(scenario())


def test_an_expired_server_certificate_fails(expired_tls_etcd_url: str, tls_pki) -> None:
    async def scenario() -> None:
        client = await AsyncClient.connect([expired_tls_etcd_url], ca_cert=str(tls_pki.ca))
        with pytest.raises(EtcdUnavailable) as excinfo:
            await client.kv.get(b"tls/x")
        await client.close()
        assert "expired" in str(excinfo.value), excinfo.value

    asyncio.run(scenario())


def test_connect_is_lazy_even_with_tls_arguments(tls_pki) -> None:
    async def scenario() -> None:
        # A dead port: connect must not raise; the first operation does.
        client = await AsyncClient.connect(
            [f"https://{host_name()}:1"], ca_cert=str(tls_pki.other_ca)
        )
        with pytest.raises(EtcdUnavailable):
            await client.kv.get(b"tls/x")
        await client.close()

    asyncio.run(scenario())


def test_with_credentials_the_handshake_fails_in_connect(
    tls_etcd_url: str, tls_pki
) -> None:
    async def scenario() -> None:
        with pytest.raises(EtcdUnavailable):
            await AsyncClient.connect(
                [tls_etcd_url],
                user="alice",
                password="alicepw",
                ca_cert=str(tls_pki.other_ca),
            )

    asyncio.run(scenario())


def test_the_ca_file_is_read_once(tls_etcd_url: str, tls_pki, tmp_path) -> None:
    async def scenario() -> None:
        ca_copy = tmp_path / "ca.pem"
        shutil.copy(tls_pki.ca, ca_copy)
        async with await AsyncClient.connect([tls_etcd_url], ca_cert=str(ca_copy)) as client:
            ca_copy.unlink()
            # The certificate lives in memory now; the removed file does
            # not matter to the first operation.
            assert await client.kv.get(b"tls/x") is None

    asyncio.run(scenario())
