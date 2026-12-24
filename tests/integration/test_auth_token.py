"""Credentials at connect and the automatic token renewal against a real
secured etcd: authentication at connect, the single renewal-and-retry of
unary operations, stream openings and the keep-alive loop, the password
change, the JWT mode with its store-revision refreshes, and the sync twin.

The shared etcd (`auth_etcd_url`) has auth enabled with a token TTL of
2 seconds; `alice` may read and write under `w/`, `bob` only reads `r/`,
`carol` has no roles. The access store was provisioned over the JSON
gateway, so these tests exercise the library, not their own setup.
"""

import asyncio
import time
from base64 import b64encode
from uuid import uuid4

import pytest

from conftest import CLUSTER_HOST, HOST_ADDRESS
from _etcd import ETCD_IMAGE

from etcd3_rpy import (
    AsyncClient,
    Client,
    Compare,
    EtcdAuthFailed,
    EtcdUnavailable,
    TxnOp,
)
from _etcd_auth import (
    STALE_JWT_TOKEN_WAIT,
    STALE_SIMPLE_TOKEN_WAIT,
    Gateway,
    wait_healthy,
)

pytestmark = pytest.mark.integration

CONNECT_HINT = "pass `user` and `password` to `connect`"


def w_key() -> bytes:
    return f"w/test/{uuid4().hex}".encode()


async def alice_client(url: str):
    return await AsyncClient.connect([url], user="alice", password="alicepw")


def idle(seconds: float) -> None:
    time.sleep(seconds)


# --- Connecting with credentials (3.4)


def test_connect_authenticates_and_operates(auth_etcd_url: str) -> None:
    async def scenario() -> None:
        async with await alice_client(auth_etcd_url) as client:
            key = w_key()
            await client.kv.put(key, b"v")
            stored = await client.kv.get(key)
            assert stored is not None and stored.value == b"v"

    asyncio.run(scenario())


def test_a_wrong_password_fails_in_connect(auth_etcd_url: str) -> None:
    async def scenario() -> None:
        with pytest.raises(EtcdAuthFailed) as excinfo:
            await AsyncClient.connect(
                [auth_etcd_url], user="alice", password="wrong"
            )
        assert excinfo.value.code == "INVALID_ARGUMENT"

    asyncio.run(scenario())


def test_an_unknown_user_fails_in_connect(auth_etcd_url: str) -> None:
    async def scenario() -> None:
        with pytest.raises(EtcdAuthFailed) as excinfo:
            await AsyncClient.connect([auth_etcd_url], user="nobody", password="pw")
        assert excinfo.value.code == "INVALID_ARGUMENT"

    asyncio.run(scenario())


def test_connect_with_credentials_while_auth_is_disabled(own_auth_etcd_url) -> None:
    """An etcd whose authentication was never enabled refuses the
    Authenticate RPC with FAILED_PRECONDITION."""
    _container, url = own_auth_etcd_url

    async def scenario() -> None:
        with pytest.raises(EtcdAuthFailed) as excinfo:
            await AsyncClient.connect([url], user="alice", password="alicepw")
        assert excinfo.value.code == "FAILED_PRECONDITION"

    asyncio.run(scenario())


def test_connect_to_a_dead_etcd_is_unavailable() -> None:
    async def scenario() -> None:
        with pytest.raises(EtcdUnavailable):
            await AsyncClient.connect(["http://127.0.0.1:1"], user="a", password="b")

    asyncio.run(scenario())


def test_connect_without_credentials_is_lazy() -> None:
    """No credentials, no traffic: the client is built against a dead
    address without a failure; the first operation is what fails."""

    async def scenario() -> None:
        client = await AsyncClient.connect(["http://127.0.0.1:1"])
        with pytest.raises(EtcdUnavailable):
            await client.kv.get(b"k")

    asyncio.run(scenario())


def test_an_operation_without_credentials_hints_at_connect(auth_etcd_url: str) -> None:
    """The etcd3-py#41 error — `user name is empty` — carries a hint."""

    async def scenario() -> None:
        async with await AsyncClient.connect([auth_etcd_url]) as client:
            with pytest.raises(EtcdAuthFailed) as excinfo:
                await client.kv.put(b"w/x", b"v")
            assert excinfo.value.code == "INVALID_ARGUMENT"
            assert any(
                CONNECT_HINT in note for note in excinfo.value.__notes__
            ), excinfo.value.__notes__

    asyncio.run(scenario())


def test_the_sync_client_connects_and_operates(auth_etcd_url: str) -> None:
    def scenario() -> None:
        with Client.connect([auth_etcd_url], user="alice", password="alicepw") as client:
            key = w_key()
            client.kv.put(key, b"v")
            stored = client.kv.get(key)
            assert stored is not None and stored.value == b"v"
        # The repr is a fixed string: no password, no address.
        assert repr(client) == "Client(<etcd>)"

    scenario()


# --- The single renewal-and-retry of unary operations (3.4)


def test_unary_operations_survive_a_token_ttl_idle(auth_etcd_url: str) -> None:
    async def scenario() -> None:
        async with await alice_client(auth_etcd_url) as client:
            key = w_key()
            await client.kv.put(key, b"v")
            idle(STALE_SIMPLE_TOKEN_WAIT)
            await client.kv.put(key, b"v2")
            stored = await client.kv.get(key)
            assert stored is not None and stored.value == b"v2"
            outcome = await client.kv.txn(
                compare=[Compare.value(key, "EQUAL", b"v2")],
                success=[TxnOp.put(key, b"v3")],
                failure=[],
            )
            assert outcome.succeeded is True

    asyncio.run(scenario())


def test_watch_after_an_idle_creates_a_working_watcher(auth_etcd_url: str) -> None:
    async def scenario() -> None:
        async with await alice_client(auth_etcd_url) as client:
            idle(STALE_SIMPLE_TOKEN_WAIT)
            key = w_key()
            stream = await client.watch.watch(key)
            async with stream:
                await client.kv.put(key, b"v")
                event = await stream.__anext__()
                assert event.kv is not None and event.kv.value == b"v"

    asyncio.run(scenario())


def test_keep_alive_after_an_idle_opens_the_stream(auth_etcd_url: str) -> None:
    async def scenario() -> None:
        async with await alice_client(auth_etcd_url) as client:
            key = w_key()
            grant = await client.lease.grant(60)
            await client.kv.put(key, b"v", lease=grant.id)
            idle(STALE_SIMPLE_TOKEN_WAIT)
            async with await client.lease.keep_alive(grant.id, interval=0.5) as stream:
                answer = await stream.__anext__()
                assert answer.id == grant.id

    asyncio.run(scenario())


def test_parallel_operations_after_an_idle_all_succeed(auth_etcd_url: str) -> None:
    async def scenario() -> None:
        async with await alice_client(auth_etcd_url) as client:
            keys = [w_key() for _ in range(20)]
            for key in keys:
                await client.kv.put(key, b"v")
            idle(STALE_SIMPLE_TOKEN_WAIT)
            results = await asyncio.gather(
                *(client.kv.get(key) for key in keys), return_exceptions=True
            )
            for stored in results:
                assert not isinstance(stored, BaseException), stored
                assert stored is not None

    asyncio.run(scenario())


def test_jwt_operations_survive_a_store_change(jwt_etcd_url: str) -> None:
    """In the JWT mode any access-store change invalidates every token
    ("revision of auth store is old"); the library re-authenticates."""

    async def scenario() -> None:
        gateway = Gateway(jwt_etcd_url)
        async with await alice_client(jwt_etcd_url) as client:
            key = w_key()
            await client.kv.put(key, b"v")
            assert gateway.root("auth/user/add", name="bumped", password="x")[0]
            stored = await client.kv.get(key)
            assert stored is not None and stored.value == b"v"

            idle(STALE_JWT_TOKEN_WAIT)
            stream = await client.watch.watch(key)
            async with stream:
                await client.kv.put(key, b"v2")
                event = await stream.__anext__()
                assert event.kv is not None and event.kv.value == b"v2"

            grant = await client.lease.grant(60)
            await client.kv.put(key, b"v3", lease=grant.id)
            async with await client.lease.keep_alive(grant.id, interval=0.5) as stream:
                answer = await stream.__anext__()
                assert answer.id == grant.id

    asyncio.run(scenario())


# --- Open streams and the token (3.5)


def test_operations_survive_an_etcd_restart() -> None:
    """The simple token dies with the restart; the library re-authenticates
    on the next operation. The container runs on a fixed host port so the
    client endpoint survives, like the plain restart test in test_errors."""

    import urllib.request

    import docker

    api = docker.from_env()
    etcd = api.containers.run(
        ETCD_IMAGE,
        command=(
            "etcd --listen-client-urls http://0.0.0.0:2379 "
            "--advertise-client-urls http://127.0.0.1:2379 "
            "--listen-peer-urls http://0.0.0.0:2380 "
            "--initial-advertise-peer-urls http://0.0.0.0:2380 "
            "--initial-cluster default=http://0.0.0.0:2380 "
            "--auth-token-ttl=2"
        ),
        detach=True,
        auto_remove=False,
        ports={"2379/tcp": ("0.0.0.0", 22380)},
    )
    url = "http://%s:22380" % HOST_ADDRESS
    gateway = Gateway(url)

    def healthy() -> bool:
        try:
            with urllib.request.urlopen(f"{url}/health", timeout=2) as response:
                return b"true" in response.read()
        except Exception:  # noqa: BLE001 - any failure means "not yet"
            return False

    for _ in range(100):
        if healthy():
            break
        time.sleep(0.3)
    else:
        etcd.remove(force=True)
        pytest.fail("etcd did not become healthy")

    try:
        assert gateway.call("auth/user/add", name="root", password="rootpw")[0]
        assert gateway.call("auth/user/grant", user="root", role="root")[0]
        assert gateway.call("auth/role/add", name="writer")[0]
        assert gateway.call(
            "auth/role/grant",
            name="writer",
            perm={"permType": "READWRITE", "key": "dy8=", "range_end": "dzA="},
        )[0]
        assert gateway.call("auth/user/add", name="alice", password="alicepw")[0]
        assert gateway.call("auth/user/grant", user="alice", role="writer")[0]
        assert gateway.call("auth/enable")[0]

        async def scenario() -> None:
            async with await alice_client(url) as client:
                await client.kv.put(b"w/restart", b"v")
                etcd.stop(timeout=5)
                while healthy():
                    time.sleep(0.2)
                etcd.start()
                for _ in range(100):
                    if healthy():
                        break
                    time.sleep(0.3)
                # The token died with the restart; the library
                # re-authenticates on the next operation.
                stored = await client.kv.get(b"w/restart")
                assert stored is not None and stored.value == b"v"

        asyncio.run(scenario())
    finally:
        etcd.remove(force=True)


def test_a_password_change_fails_the_next_operation(own_auth_etcd_url) -> None:
    """The password change hits the test's own user, never the shared
    `alice` of the session fixture."""
    _container, url = own_auth_etcd_url
    gateway = Gateway(url)
    assert gateway.call("auth/user/add", name="root", password="rootpw")[0]
    assert gateway.call("auth/user/grant", user="root", role="root")[0]
    assert gateway.call("auth/user/add", name="alice", password="alicepw")[0]
    assert gateway.call("auth/role/add", name="writer")[0]
    assert gateway.call(
        "auth/role/grant",
        name="writer",
        perm={"permType": "READWRITE", "key": "dy8=", "range_end": "dzA="},
    )[0]
    assert gateway.call("auth/user/grant", user="alice", role="writer")[0]
    assert gateway.call("auth/enable")[0]

    async def scenario() -> None:
        async with await alice_client(url) as client:
            await client.kv.put(b"w/pw", b"v")
            assert gateway.root(
                "auth/user/changepw", name="alice", password="brandnew"
            )[0]
            # The credentials are no longer valid: the retry must not mask
            # the failure.
            with pytest.raises(EtcdAuthFailed) as excinfo:
                await client.kv.put(b"w/pw", b"v2")
            assert excinfo.value.code == "INVALID_ARGUMENT"
        # A client with the new password works.
        async with await AsyncClient.connect(
            [url], user="alice", password="brandnew"
        ) as fresh:
            await fresh.kv.put(b"w/pw", b"v3")

    asyncio.run(scenario())


def test_a_watcher_delivers_after_a_token_ttl_idle(auth_etcd_url: str) -> None:
    async def scenario() -> None:
        async with await alice_client(auth_etcd_url) as client:
            key = w_key()
            stream = await client.watch.watch(key)
            async with stream:
                idle(STALE_SIMPLE_TOKEN_WAIT)
                await client.kv.put(key, b"v")
                event = await stream.__anext__()
                assert event.kv is not None and event.kv.value == b"v"

    asyncio.run(scenario())


def test_a_keep_alive_stream_survives_the_token_ttl(auth_etcd_url: str) -> None:
    async def scenario() -> None:
        async with await alice_client(auth_etcd_url) as client:
            grant = await client.lease.grant(60)
            await client.kv.put(w_key(), b"v", lease=grant.id)
            async with await client.lease.keep_alive(grant.id, interval=0.5) as stream:
                await stream.__anext__()
                # Three token TTLs of renewals; each one slides the token.
                idle(3 * STALE_SIMPLE_TOKEN_WAIT)
                answer = await stream.__anext__()
                assert answer.id == grant.id
                state = await client.lease.time_to_live(grant.id)
                assert state is not None

    asyncio.run(scenario())


def test_a_keep_alive_stream_ends_after_a_password_change(auth_etcd_url: str) -> None:
    """The renewal answers keep coming until the token stops being
    accepted; then the stream ends with EtcdAuthFailed and a fresh
    keep_alive works with the new password."""

    async def scenario() -> None:
        gateway = Gateway(auth_etcd_url)
        user = f"pw-{uuid4().hex[:8]}"
        role = f"pw-{uuid4().hex[:8]}"
        assert gateway.root("auth/role/add", name=role)[0]
        assert gateway.root(
            "auth/role/grant",
            name=role,
            perm={"permType": "READWRITE", "key": b64encode(b"w/").decode(), "range_end": b64encode(b"w0").decode()},
        )[0]
        assert gateway.root("auth/user/add", name=user, password="pw")[0]
        assert gateway.root("auth/user/grant", user=user, role=role)[0]
        async with await AsyncClient.connect(
            [auth_etcd_url], user=user, password="pw"
        ) as client:
            grant = await client.lease.grant(60)
            await client.kv.put(w_key(), b"v", lease=grant.id)
            stream = await client.lease.keep_alive(grant.id, interval=0.4)
            await stream.__anext__()
            assert gateway.root(
                "auth/user/changepw", name=user, password="oncemore"
            )[0]
            deadline = time.monotonic() + 15
            while True:
                try:
                    await asyncio.wait_for(stream.__anext__(), timeout=2)
                except asyncio.TimeoutError:
                    if time.monotonic() > deadline:
                        pytest.fail("the stream never ended after the password change")
                    continue
                except EtcdAuthFailed as failure:
                    assert failure.code == "INVALID_ARGUMENT"
                    break
            # The outcome repeats.
            with pytest.raises(EtcdAuthFailed):
                await stream.__anext__()
            await stream.aclose()
        async with await AsyncClient.connect(
            [auth_etcd_url], user=user, password="oncemore"
        ) as fresh:
            async with await fresh.lease.keep_alive(grant.id, interval=0.5) as revived:
                answer = await revived.__anext__()
                assert answer.id == grant.id
            await fresh.lease.revoke(grant.id)

    asyncio.run(scenario())


def test_a_revoked_permission_ends_the_keep_alive_stream(auth_etcd_url: str) -> None:
    """Without the write right on the lease's keys etcd refuses every
    renewal; the stream ends with EtcdAuthFailed PERMISSION_DENIED and is
    not reopened."""

    async def scenario() -> None:
        gateway = Gateway(auth_etcd_url)
        role = f"rv-{uuid4().hex[:8]}"
        user = f"rv-{uuid4().hex[:8]}"
        assert gateway.root("auth/role/add", name=role)[0]
        assert gateway.root(
            "auth/role/grant",
            name=role,
            perm={"permType": "READWRITE", "key": b64encode(b"w/").decode(), "range_end": b64encode(b"w0").decode()},
        )[0]
        assert gateway.root("auth/user/add", name=user, password="pw")[0]
        assert gateway.root("auth/user/grant", user=user, role=role)[0]
        async with await AsyncClient.connect(
            [auth_etcd_url], user=user, password="pw"
        ) as client:
            grant = await client.lease.grant(60)
            await client.kv.put(w_key(), b"v", lease=grant.id)
            stream = await client.lease.keep_alive(grant.id, interval=0.4)
            await stream.__anext__()
            # The gateway's revoke request carries the role in `role`.
            assert gateway.root(
                "auth/role/revoke",
                role=role,
                key=b"w/",
                range_end=b"w0",
            )[0]
            deadline = time.monotonic() + 15
            while True:
                try:
                    await asyncio.wait_for(stream.__anext__(), timeout=2)
                except asyncio.TimeoutError:
                    if time.monotonic() > deadline:
                        pytest.fail("the stream never ended after the revocation")
                    continue
                except EtcdAuthFailed as failure:
                    assert failure.code == "PERMISSION_DENIED"
                    break
            with pytest.raises(EtcdAuthFailed):
                await stream.__anext__()
            await stream.aclose()

    asyncio.run(scenario())


def test_a_closed_client_ends_the_jwt_stream_with_auth_failed(jwt_etcd_url: str) -> None:
    """After `close()` the stream keeps renewing on its clones — until the
    JWT expires; recovery has nothing to authenticate with, so the stream
    ends with the stale-token failure."""

    async def scenario() -> None:
        client = await alice_client(jwt_etcd_url)
        grant = await client.lease.grant(60)
        await client.kv.put(w_key(), b"v", lease=grant.id)
        stream = await client.lease.keep_alive(grant.id, interval=0.4)
        await stream.__anext__()
        client.close()
        idle(STALE_JWT_TOKEN_WAIT + 2)
        deadline = time.monotonic() + 15
        while True:
            try:
                await asyncio.wait_for(stream.__anext__(), timeout=2)
            except asyncio.TimeoutError:
                if time.monotonic() > deadline:
                    pytest.fail("the closed-client stream never ended")
                continue
            except EtcdAuthFailed as failure:
                assert failure.code == "UNAUTHENTICATED"
                break
        with pytest.raises(EtcdAuthFailed):
            await stream.__anext__()
        await stream.aclose()

    asyncio.run(scenario())


def test_a_jwt_watcher_delivers_after_the_token_expiry(jwt_etcd_url: str) -> None:
    async def scenario() -> None:
        async with await alice_client(jwt_etcd_url) as client:
            key = w_key()
            stream = await client.watch.watch(key)
            async with stream:
                idle(STALE_JWT_TOKEN_WAIT + 2)
                await client.kv.put(key, b"v")
                event = await stream.__anext__()
                assert event.kv is not None and event.kv.value == b"v"

    asyncio.run(scenario())
