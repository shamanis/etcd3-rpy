"""Certificate identity: a client with `cert` and `key` and no credentials
acts as the etcd user named by the certificate's CN — no `Authenticate`,
no token — while the server checks client certificates (`mtls_etcd_url`).

The mTLS etcd was provisioned over its JSON gateway: `root` (password and
the `root` role), `alice` — a certificate-only writer of `w/`, `bob` — a
reader of `r/`, `carol` — no roles. Client certificates exist for `root`,
`alice` and `nobody` (the test CA), and for `alice` signed by another CA.
"""

import asyncio
import time
from uuid import uuid4

import pytest

from etcd3_rpy import (
    AsyncClient,
    Client,
    EtcdAuthFailed,
    EtcdRequestError,
    EtcdUnavailable,
)

pytestmark = pytest.mark.integration

STALE_TOKEN_WAIT = 5.0


def identity(tls_pki, name: str) -> dict:
    cert, key = tls_pki.clients[name]
    return {"ca_cert": str(tls_pki.ca), "cert": str(cert), "key": str(key)}


def w_key() -> bytes:
    return f"w/test/{uuid4().hex}".encode()


def test_the_certificate_identity_has_its_roles(mtls_etcd_url: str, tls_pki) -> None:
    async def scenario() -> None:
        async with await AsyncClient.connect([mtls_etcd_url], **identity(tls_pki, "alice")) as alice:
            key = w_key()
            await alice.kv.put(key, b"v")
            stored = await alice.kv.get(key)
            assert stored is not None and stored.value == b"v"
            with pytest.raises(EtcdAuthFailed) as denied:
                await alice.kv.put(b"r/outside", b"v")
            assert denied.value.code == "PERMISSION_DENIED"

    asyncio.run(scenario())


def test_an_unknown_common_name_is_denied(mtls_etcd_url: str, tls_pki) -> None:
    async def scenario() -> None:
        async with await AsyncClient.connect([mtls_etcd_url], **identity(tls_pki, "nobody")) as nobody:
            # A data operation reports an identity failure...
            with pytest.raises(EtcdAuthFailed) as denied:
                await nobody.kv.put(b"w/any", b"v")
            assert denied.value.code == "PERMISSION_DENIED"
            # ...while management reports the unknown name.
            with pytest.raises(EtcdRequestError) as missing:
                await nobody.auth.user_list()
            assert missing.value.code == "FAILED_PRECONDITION"

    asyncio.run(scenario())


def test_credentials_win_over_the_certificate(mtls_etcd_url: str, tls_pki) -> None:
    async def scenario() -> None:
        async with await AsyncClient.connect(
            [mtls_etcd_url], user="bob", password="bobpw", **identity(tls_pki, "alice")
        ) as bob:
            # bob only reads r/: the certificate in the handshake does not
            # promote the identity.
            assert await bob.kv.get(b"r/anything") is None
            with pytest.raises(EtcdAuthFailed) as denied:
                await bob.kv.put(w_key(), b"v")
            assert denied.value.code == "PERMISSION_DENIED"

    asyncio.run(scenario())


def test_a_missing_client_certificate_is_a_network_error(
    mtls_etcd_url: str, tls_pki
) -> None:
    async def scenario() -> None:
        client = await AsyncClient.connect([mtls_etcd_url], ca_cert=str(tls_pki.ca))
        with pytest.raises(EtcdUnavailable) as excinfo:
            await client.kv.get(b"r/x")
        await client.close()
        # TLS 1.3 races the alert against the server's close: the cause
        # is the alert name when it arrives, otherwise the transport
        # close the client observes.
        message = str(excinfo.value)
        assert (
            "CertificateRequired" in message
            or "connection closed" in message
            or "broken pipe" in message
        ), excinfo.value

    asyncio.run(scenario())


def test_a_client_certificate_of_another_ca_is_a_network_error(
    mtls_etcd_url: str, tls_pki
) -> None:
    async def scenario() -> None:
        cert, key = tls_pki.clients["alice-other"]
        client = await AsyncClient.connect(
            [mtls_etcd_url], ca_cert=str(tls_pki.ca), cert=str(cert), key=str(key)
        )
        with pytest.raises(EtcdUnavailable) as excinfo:
            await client.kv.get(b"r/x")
        await client.close()
        message = str(excinfo.value)
        assert (
            "UnknownCA" in message
            or "connection closed" in message
            or "broken pipe" in message
        ), excinfo.value

    asyncio.run(scenario())


def test_the_root_certificate_manages(mtls_etcd_url: str, tls_pki) -> None:
    async def scenario() -> None:
        async with await AsyncClient.connect([mtls_etcd_url], **identity(tls_pki, "root")) as root:
            names = await root.auth.user_list()
            assert {"root", "alice", "bob", "carol"} <= set(names)

    asyncio.run(scenario())


def test_without_the_server_side_check_a_certificate_is_no_identity(
    tls_auth_etcd_url: str, tls_pki
) -> None:
    async def scenario() -> None:
        # The TLS etcd with auth enabled does not check client
        # certificates: a certificate alone still arrives nameless.
        async with await AsyncClient.connect(
            [tls_auth_etcd_url], **identity(tls_pki, "nobody")
        ) as client:
            with pytest.raises(EtcdAuthFailed) as empty:
                await client.kv.get(b"x")
            assert empty.value.code == "INVALID_ARGUMENT"

    asyncio.run(scenario())


def test_a_watcher_and_a_lease_serve_the_certificate_identity(
    mtls_etcd_url: str, tls_pki
) -> None:
    async def scenario() -> None:
        async with await AsyncClient.connect([mtls_etcd_url], **identity(tls_pki, "root")) as root:
            await root.kv.put(b"w/watch-ready", b"1")

        async with await AsyncClient.connect([mtls_etcd_url], **identity(tls_pki, "alice")) as alice:
            stream = await alice.watch.watch(b"w/", prefix=True)
            async with stream:
                lease = await alice.lease.grant(10)
                await alice.kv.put(w_key(), b"v", lease=lease.id)
                keep_alive = await alice.lease.keep_alive(lease.id, interval=0.5)
                async with keep_alive:
                    # The watcher sees the root's earlier write and the
                    # stream delivers at least one renewal.
                    event = await asyncio.wait_for(stream.__anext__(), timeout=10)
                    assert event.kv is not None
                    await asyncio.wait_for(keep_alive.__anext__(), timeout=10)

    asyncio.run(scenario())


def test_the_certificate_identity_has_no_token_to_expire(
    mtls_etcd_url: str, tls_pki
) -> None:
    async def scenario() -> None:
        async with await AsyncClient.connect([mtls_etcd_url], **identity(tls_pki, "alice")) as alice:
            # Longer than the simple-token TTL of this instance (2 s):
            # without a token nothing can go stale.
            time.sleep(STALE_TOKEN_WAIT)
            assert await alice.kv.get(b"w/anything") is None

    asyncio.run(scenario())


def test_certificate_only_users(mtls_etcd_url: str, tls_auth_etcd_url: str, tls_pki) -> None:
    async def scenario() -> None:
        # On the mTLS instance root works by certificate...
        async with await AsyncClient.connect([mtls_etcd_url], **identity(tls_pki, "root")) as root:
            created = await root.auth.user_add("dave")
            assert created.header.revision >= 0
            dave = await root.auth.user_get("dave")
            assert dave.roles == []

        # ...and on the TLS instance by password: a certificate-only user
        # refuses a password login for good.
        ca = str(tls_pki.ca)
        async with await AsyncClient.connect(
            [tls_auth_etcd_url], user="root", password="rootpw", ca_cert=ca
        ) as root:
            await root.auth.user_add("certuser")
            with pytest.raises(EtcdAuthFailed) as refused:
                await AsyncClient.connect(
                    [tls_auth_etcd_url], user="certuser", password="x", ca_cert=ca
                )
            assert refused.value.code == "UNKNOWN"
            # user_change_password passes but sets no password: the user
            # stays certificate-only.
            await root.auth.user_change_password("certuser", "newpw")
            with pytest.raises(EtcdAuthFailed) as still:
                await AsyncClient.connect(
                    [tls_auth_etcd_url], user="certuser", password="newpw", ca_cert=ca
                )
            assert still.value.code == "UNKNOWN"

    asyncio.run(scenario())


def test_the_sync_client_uses_the_certificate_identity(
    mtls_etcd_url: str, tls_pki
) -> None:
    with Client.connect([mtls_etcd_url], **identity(tls_pki, "alice")) as alice:
        key = w_key()
        alice.kv.put(key, b"v")
        stored = alice.kv.get(key)
        assert stored is not None and stored.value == b"v"
        with pytest.raises(EtcdAuthFailed) as denied:
            alice.kv.put(b"r/outside", b"v")
        assert denied.value.code == "PERMISSION_DENIED"
    # No client certificate: the lazy connect succeeds, the first
    # operation fails the handshake.
    with Client.connect([mtls_etcd_url], ca_cert=str(tls_pki.ca)) as anonymous:
        with pytest.raises(EtcdUnavailable) as refused:
            anonymous.kv.get(b"r/x")
    # TLS 1.3 races the server's alert against its connection close: the
    # sync handshake may surface the transport close instead of the alert
    # name. The scenario - the handshake is rejected and a network error
    # is raised - is identical.
    message = str(refused.value)
    assert "CertificateRequired" in message or "connection closed" in message or "broken pipe" in message, refused.value
