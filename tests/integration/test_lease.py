"""Lease operations against a real etcd: grants with the server's minimum
TTL and requested identifiers, revocations with their keys, lease state,
one-shot renewals, and the background keep-alive stream — its confirmed
creation, renewal, losses, cuts, stopping, and the sync twin."""

import asyncio
import contextlib
import gc
import threading
import time
from uuid import uuid4

import pytest

from conftest import CLUSTER_HOST, HOST_ADDRESS
from _etcd import ETCD_IMAGE

from etcd3_rpy import (
    AsyncClient,
    Client,
    EtcdInvalidArgument,
    EtcdLeaseExpired,
    EtcdRequestError,
    EtcdUnavailable,
)

pytestmark = pytest.mark.integration

# The server's minimum TTL in the default etcd 3.5 configuration: grants
# below it are silently raised to it, so expiry tests wait in seconds, not
# milliseconds.
MINIMUM_TTL = 2


def a_key() -> bytes:
    return f"lease/{uuid4().hex}".encode()


async def assert_gone_soon(client, lease_id: int) -> None:
    """Wait until the lease disappears (its TTL is the server minimum)."""
    for _ in range(40):
        state = await client.lease.time_to_live(lease_id)
        if state is None:
            return
        await asyncio.sleep(0.2)
    pytest.fail("the lease did not expire in time")


# --- Grants and lease state (4.1) ---


def test_grant_and_time_to_live(etcd_url: str) -> None:
    async def scenario() -> None:
        async with await AsyncClient.connect([etcd_url]) as client:
            grant = await client.lease.grant(60)
            assert grant.id > 0
            assert grant.ttl >= 60
            assert grant.header.revision > 0

            state = await client.lease.time_to_live(grant.id)
            assert state is not None
            assert state.id == grant.id
            # The remaining time counts down from the granted TTL.
            assert state.ttl <= grant.ttl
            assert state.granted_ttl == grant.ttl
            assert state.keys == []

            # Without `keys=True` the query carries no keys even when the
            # lease holds some.
            await client.kv.put(a_key(), b"v", lease=grant.id)
            plain = await client.lease.time_to_live(grant.id)
            assert plain is not None
            assert plain.keys == []
            listed = await client.lease.time_to_live(grant.id, keys=True)
            assert listed is not None
            assert len(listed.keys) == 1

            revoked = await client.lease.revoke(grant.id)
            assert revoked.header.revision > 0

    asyncio.run(scenario())


def test_grant_raises_a_small_ttl_to_the_server_minimum(etcd_url: str) -> None:
    async def scenario() -> None:
        async with await AsyncClient.connect([etcd_url]) as client:
            grant = await client.lease.grant(1)
            # etcd granted it anyway, on its own minimum, and says so.
            assert grant.ttl >= MINIMUM_TTL
            assert await client.lease.time_to_live(grant.id) is not None
            await client.lease.revoke(grant.id)

    asyncio.run(scenario())


def test_grant_with_a_requested_identifier(etcd_url: str) -> None:
    async def scenario() -> None:
        async with await AsyncClient.connect([etcd_url]) as client:
            requested = 123456789012 + uuid4().int % 10**9
            grant = await client.lease.grant(60, lease_id=requested)
            assert grant.id == requested
            assert await client.lease.time_to_live(grant.id) is not None
            await client.lease.revoke(grant.id)

    asyncio.run(scenario())


def test_grant_rejects_a_duplicate_identifier(etcd_url: str) -> None:
    async def scenario() -> None:
        async with await AsyncClient.connect([etcd_url]) as client:
            requested = 123456789012 + uuid4().int % 10**9
            await client.lease.grant(60, lease_id=requested)
            with pytest.raises(EtcdRequestError) as excinfo:
                await client.lease.grant(60, lease_id=requested)
            assert excinfo.value.code == "FAILED_PRECONDITION"
            await client.lease.revoke(requested)

    asyncio.run(scenario())


def test_grant_rejects_an_oversized_ttl(etcd_url: str) -> None:
    async def scenario() -> None:
        async with await AsyncClient.connect([etcd_url]) as client:
            with pytest.raises(EtcdRequestError) as excinfo:
                await client.lease.grant(9_000_000_001)
            assert excinfo.value.code == "OUT_OF_RANGE"

    asyncio.run(scenario())


def test_time_to_live_lists_the_attached_keys(etcd_url: str) -> None:
    async def scenario() -> None:
        async with await AsyncClient.connect([etcd_url]) as client:
            lease = await client.lease.grant(60)
            first = a_key()
            second = a_key()
            await client.kv.put(first, b"v", lease=lease.id)
            await client.kv.put(second, b"v", lease=lease.id)

            state = await client.lease.time_to_live(lease.id, keys=True)
            assert state is not None
            assert sorted(state.keys) == sorted([first, second])

            await client.kv.delete(first)
            state = await client.lease.time_to_live(lease.id, keys=True)
            assert state is not None
            assert state.keys == [second]
            await client.lease.revoke(lease.id)

    asyncio.run(scenario())


def test_leases_lists_live_leases(etcd_url: str) -> None:
    async def scenario() -> None:
        async with await AsyncClient.connect([etcd_url]) as client:
            kept = await client.lease.grant(60)
            dropped = await client.lease.grant(60)
            ids = await client.lease.leases()
            assert kept.id in ids
            assert dropped.id in ids

            await client.lease.revoke(dropped.id)
            ids = await client.lease.leases()
            assert kept.id in ids
            assert dropped.id not in ids
            await client.lease.revoke(kept.id)

    asyncio.run(scenario())


def test_lease_argument_checks_happen_without_a_server() -> None:
    async def scenario() -> None:
        # The dead port proves the refusal happens before the network.
        client = await AsyncClient.connect(["http://127.0.0.1:1"])
        with pytest.raises(EtcdInvalidArgument):
            await client.lease.grant(0)
        with pytest.raises(EtcdInvalidArgument):
            await client.lease.grant(-5)
        with pytest.raises(EtcdInvalidArgument):
            await client.lease.grant(60, lease_id=-1)
        with pytest.raises(EtcdInvalidArgument):
            await client.lease.revoke(0)
        with pytest.raises(EtcdInvalidArgument):
            await client.lease.revoke(-7)
        with pytest.raises(EtcdInvalidArgument):
            await client.lease.time_to_live(0)
        with pytest.raises(EtcdInvalidArgument):
            await client.lease.refresh(0)
        with pytest.raises(EtcdInvalidArgument):
            await client.lease.keep_alive(0)
        with pytest.raises(EtcdInvalidArgument):
            await client.lease.keep_alive(1, interval=0.0)
        with pytest.raises(EtcdInvalidArgument):
            await client.lease.keep_alive(1, interval=float("nan"))
        with pytest.raises(EtcdInvalidArgument):
            await client.lease.keep_alive(1, interval=float("inf"))

    asyncio.run(scenario())


# --- Revocation and expiry (4.2) ---


def test_revoke_deletes_the_attached_keys_in_one_revision(etcd_url: str) -> None:
    async def scenario() -> None:
        async with await AsyncClient.connect([etcd_url]) as client:
            lease = await client.lease.grant(60)
            leased_a = a_key()
            leased_b = a_key()
            free = a_key()
            await client.kv.put(leased_a, b"v", lease=lease.id)
            await client.kv.put(leased_b, b"v", lease=lease.id)
            before = (await client.kv.put(free, b"v")).header.revision

            response = await client.lease.revoke(lease.id)
            assert response.header.revision == before + 1
            assert await client.kv.get(leased_a) is None
            assert await client.kv.get(leased_b) is None
            assert await client.kv.get(free) is not None

    asyncio.run(scenario())


def test_revoking_a_lease_without_keys_keeps_the_revision(etcd_url: str) -> None:
    async def scenario() -> None:
        async with await AsyncClient.connect([etcd_url]) as client:
            lease = await client.lease.grant(60)
            probe = a_key()
            before = (await client.kv.put(probe, b"v")).header.revision

            response = await client.lease.revoke(lease.id)
            assert response.header.revision == before

    asyncio.run(scenario())


def test_lease_operations_on_a_gone_lease_raise_expired(etcd_url: str) -> None:
    async def scenario() -> None:
        async with await AsyncClient.connect([etcd_url]) as client:
            lease = await client.lease.grant(60)
            await client.lease.revoke(lease.id)

            # Revoke is idempotent only while the lease exists; afterwards
            # the loss of the lease is its own exception, still a request
            # error with NOT_FOUND.
            with pytest.raises(EtcdLeaseExpired) as excinfo:
                await client.lease.revoke(lease.id)
            assert isinstance(excinfo.value, EtcdRequestError)
            assert excinfo.value.code == "NOT_FOUND"

            # A key cannot attach to it either, and nothing is written.
            key = a_key()
            with pytest.raises(EtcdLeaseExpired):
                await client.kv.put(key, b"v", lease=lease.id)
            assert await client.kv.get(key) is None

    asyncio.run(scenario())


def test_expiry_deletes_the_keys_and_the_lease(etcd_url: str) -> None:
    async def scenario() -> None:
        async with await AsyncClient.connect([etcd_url]) as client:
            lease = await client.lease.grant(MINIMUM_TTL)
            leased = a_key()
            free = a_key()
            await client.kv.put(leased, b"v", lease=lease.id)
            await client.kv.put(free, b"v")

            # The keys of the lease go away on their own; other keys stay.
            for _ in range(40):
                if await client.kv.get(leased) is None:
                    break
                await asyncio.sleep(0.2)
            assert await client.kv.get(leased) is None
            assert await client.kv.get(free) is not None

            state = await client.lease.time_to_live(lease.id)
            assert state is None
            with pytest.raises(EtcdLeaseExpired):
                await client.kv.put(a_key(), b"v", lease=lease.id)
            with pytest.raises(EtcdLeaseExpired):
                await client.lease.revoke(lease.id)

    asyncio.run(scenario())


# --- One-shot renewals (4.3) ---


def test_refresh_resets_the_remaining_time(etcd_url: str) -> None:
    async def scenario() -> None:
        async with await AsyncClient.connect([etcd_url]) as client:
            grant = await client.lease.grant(60)
            await asyncio.sleep(1.2)

            renewal = await client.lease.refresh(grant.id)
            assert renewal.id == grant.id
            assert renewal.ttl == grant.ttl
            state = await client.lease.time_to_live(grant.id)
            assert state is not None
            assert state.ttl >= grant.ttl - 1
            await client.lease.revoke(grant.id)

    asyncio.run(scenario())


def test_refresh_of_a_gone_lease_raises_expired(etcd_url: str) -> None:
    async def scenario() -> None:
        async with await AsyncClient.connect([etcd_url]) as client:
            lease = await client.lease.grant(60)
            await client.lease.revoke(lease.id)
            with pytest.raises(EtcdLeaseExpired):
                await client.lease.refresh(lease.id)

    asyncio.run(scenario())


# --- The keep-alive stream (4.4) ---


def test_keep_alive_creates_a_confirmed_stream(etcd_url: str) -> None:
    async def scenario() -> None:
        async with await AsyncClient.connect([etcd_url]) as client:
            grant = await client.lease.grant(60)
            await asyncio.sleep(1.2)

            # A short interval: with the default (a third of the TTL) the
            # next scheduled renewal would be twenty seconds out.
            stream = await client.lease.keep_alive(grant.id, interval=0.3)
            # The call returns only after a confirmed renewal.
            state = await client.lease.time_to_live(grant.id)
            assert state is not None
            assert state.ttl >= grant.ttl - 1

            renewal = await asyncio.wait_for(stream.__anext__(), 5)
            assert renewal.id == grant.id
            assert renewal.ttl == grant.ttl
            await stream.aclose()
            with pytest.raises(StopAsyncIteration):
                await asyncio.wait_for(stream.__anext__(), 2)
            await client.lease.revoke(grant.id)

    asyncio.run(scenario())


def test_keep_alive_of_a_gone_lease_raises_expired(etcd_url: str) -> None:
    async def scenario() -> None:
        async with await AsyncClient.connect([etcd_url]) as client:
            lease = await client.lease.grant(60)
            await client.lease.revoke(lease.id)
            with pytest.raises(EtcdLeaseExpired):
                await client.lease.keep_alive(lease.id)

    asyncio.run(scenario())


def test_keep_alive_without_a_server_raises_unavailable(etcd_url: str) -> None:
    async def scenario() -> None:
        client = await AsyncClient.connect(["http://127.0.0.1:1"])
        with pytest.raises(EtcdUnavailable):
            await client.lease.keep_alive(1)
        await client.close()

    asyncio.run(scenario())


def test_keep_alive_outlives_double_the_ttl(etcd_url: str) -> None:
    async def scenario() -> None:
        lease_client = await AsyncClient.connect([etcd_url])
        holder = await AsyncClient.connect([etcd_url])
        try:
            grant = await lease_client.lease.grant(MINIMUM_TTL)
            key = a_key()
            await lease_client.kv.put(key, b"v", lease=grant.id)

            stream = await lease_client.lease.keep_alive(grant.id, interval=0.5)
            # The lease outlives more than twice its TTL — the background
            # task renews it without any Python participation.
            await asyncio.sleep(MINIMUM_TTL * 2 + 1)
            state = await holder.lease.time_to_live(grant.id)
            assert state is not None, "the lease died while the stream was open"
            assert await holder.kv.get(key) is not None

            answers = 0
            while True:
                renewal = await asyncio.wait_for(stream.__anext__(), 2)
                assert renewal.id == grant.id
                answers += 1
                if answers >= 3:
                    break
            await stream.aclose()

            # Without renewals the lease expires and takes its key along.
            await assert_gone_soon(holder, grant.id)
            assert await holder.kv.get(key) is None
        finally:
            await lease_client.close()
            await holder.close()

    asyncio.run(asyncio.wait_for(scenario(), 60))


def test_a_short_interval_brings_many_answers(etcd_url: str) -> None:
    async def scenario() -> None:
        async with await AsyncClient.connect([etcd_url]) as client:
            grant = await client.lease.grant(60)
            stream = await client.lease.keep_alive(grant.id, interval=0.2)
            started = time.monotonic()
            answers = 0
            while answers < 3:
                renewal = await asyncio.wait_for(stream.__anext__(), 5)
                assert renewal.id == grant.id
                answers += 1
            assert time.monotonic() - started < 5
            await stream.aclose()
            await client.lease.revoke(grant.id)

    asyncio.run(scenario())


def test_a_revocation_ends_the_stream_with_expired(etcd_url: str) -> None:
    async def scenario() -> None:
        async with await AsyncClient.connect([etcd_url]) as client:
            grant = await client.lease.grant(60)
            stream = await client.lease.keep_alive(grant.id, interval=0.3)
            await asyncio.wait_for(stream.__anext__(), 5)

            await client.lease.revoke(grant.id)
            with pytest.raises(EtcdLeaseExpired) as excinfo:
                await asyncio.wait_for(stream.__anext__(), 5)
            assert excinfo.value.code == "NOT_FOUND"
            # The outcome sticks.
            with pytest.raises(EtcdLeaseExpired):
                await asyncio.wait_for(stream.__anext__(), 2)

    asyncio.run(scenario())


def test_a_cancelled_anext_does_not_lose_answers(etcd_url: str) -> None:
    async def scenario() -> None:
        async with await AsyncClient.connect([etcd_url]) as client:
            grant = await client.lease.grant(60)
            stream = await client.lease.keep_alive(grant.id, interval=0.3)
            first = await asyncio.wait_for(stream.__anext__(), 5)
            assert first.id == grant.id

            for _ in range(3):
                task = asyncio.ensure_future(stream.__anext__())
                await asyncio.sleep(0.05)  # let it park in the wake wait
                task.cancel()
                with contextlib.suppress(asyncio.CancelledError):
                    await task

            # The next read is exactly the next answer: nothing lost.
            answer = await asyncio.wait_for(stream.__anext__(), 5)
            assert answer.id == grant.id
            await stream.aclose()
            await client.lease.revoke(grant.id)

    asyncio.run(scenario())


# --- Cuts: etcd stops mid-renewal (4.5) ---


def run_own_etcd(port: int):
    """A docker-managed etcd on a fixed host port; the caller removes it."""
    import docker

    return docker.from_env().containers.run(
        ETCD_IMAGE,
        command=(
            "etcd --listen-client-urls http://0.0.0.0:2379 "
            "--advertise-client-urls http://127.0.0.1:2379 "
            "--listen-peer-urls http://0.0.0.0:2380 "
            "--initial-advertise-peer-urls http://0.0.0.0:2380 "
            "--initial-cluster default=http://0.0.0.0:2380"
        ),
        detach=True,
        auto_remove=False,
        ports={"2379/tcp": ("0.0.0.0", port)},
    )


async def wait_healthy(url: str) -> None:
    import urllib.request

    for _ in range(100):
        try:
            with urllib.request.urlopen(f"{url}/health", timeout=2) as response:
                if b"true" in response.read():
                    return
        except Exception:  # noqa: BLE001 - any failure means "not yet"
            await asyncio.sleep(0.3)
    pytest.fail("etcd did not become healthy")


def test_stopping_etcd_ends_the_stream_with_unavailable() -> None:
    """A cut is a network failure, not a lost lease; it sticks, and the
    library never resumes on its own — a fresh stream is the caller's call."""

    async def scenario() -> None:
        etcd = run_own_etcd(22431)
        url = "http://%s:22431" % HOST_ADDRESS
        try:
            await wait_healthy(url)
            client = await AsyncClient.connect([url])
            grant = await client.lease.grant(60)
            stream = await client.lease.keep_alive(grant.id, interval=0.3)
            first = await asyncio.wait_for(stream.__anext__(), 10)
            assert first.id == grant.id

            etcd.stop(timeout=5)
            # The stop takes seconds, and renewals keep flowing until the
            # connection actually dies: drain the buffered answers until
            # the stream reports the cut.
            started = time.monotonic()
            raised_at = None
            while time.monotonic() - started < 15:
                try:
                    await asyncio.wait_for(stream.__anext__(), 2)
                except EtcdUnavailable:
                    raised_at = time.monotonic() - started
                    break
                except asyncio.TimeoutError:
                    continue
            assert raised_at is not None, "the cut never surfaced as unavailable"
            assert raised_at < 15
            with pytest.raises(EtcdUnavailable):
                await asyncio.wait_for(stream.__anext__(), 2)

            etcd.start()
            await wait_healthy(url)
            # The broken stream stays dead even with etcd back.
            with pytest.raises(EtcdUnavailable):
                await asyncio.wait_for(stream.__anext__(), 2)

            # The lease survived the cut (it was renewed seconds ago); a
            # fresh stream renews it again.
            fresh = await client.lease.keep_alive(grant.id, interval=0.3)
            answer = await asyncio.wait_for(fresh.__anext__(), 10)
            assert answer.id == grant.id
            await fresh.aclose()
            await stream.aclose()
            await client.close()
        finally:
            with contextlib.suppress(Exception):
                etcd.remove(force=True)

    asyncio.run(asyncio.wait_for(scenario(), 240))


# --- Stopping the renewal and the stream's lifetime (4.6) ---


def test_aclose_stops_the_renewal(etcd_url: str) -> None:
    async def scenario() -> None:
        async with await AsyncClient.connect([etcd_url]) as client:
            grant = await client.lease.grant(MINIMUM_TTL)
            stream = await client.lease.keep_alive(grant.id, interval=0.3)
            await asyncio.wait_for(stream.__anext__(), 5)
            await stream.aclose()
            with pytest.raises(StopAsyncIteration):
                await asyncio.wait_for(stream.__anext__(), 2)
            # Without renewals the lease dies on its own TTL.
            await assert_gone_soon(client, grant.id)

    asyncio.run(asyncio.wait_for(scenario(), 60))


def test_the_context_manager_stops_the_renewal(etcd_url: str) -> None:
    async def scenario() -> None:
        async with await AsyncClient.connect([etcd_url]) as client:
            grant = await client.lease.grant(60)
            async with await client.lease.keep_alive(grant.id, interval=0.3) as stream:
                await asyncio.wait_for(stream.__anext__(), 5)
            with pytest.raises(StopAsyncIteration):
                await asyncio.wait_for(stream.__anext__(), 2)
            await client.lease.revoke(grant.id)

    asyncio.run(scenario())


def test_dropping_the_reference_stops_the_renewal(etcd_url: str) -> None:
    async def scenario() -> None:
        async with await AsyncClient.connect([etcd_url]) as client:
            grant = await client.lease.grant(MINIMUM_TTL)
            stream = await client.lease.keep_alive(grant.id, interval=0.3)
            await asyncio.wait_for(stream.__anext__(), 5)
            del stream
            gc.collect()
            await asyncio.sleep(0.2)
            await assert_gone_soon(client, grant.id)

    asyncio.run(asyncio.wait_for(scenario(), 60))


def test_the_stream_survives_client_close(etcd_url: str) -> None:
    async def scenario() -> None:
        watcher = await AsyncClient.connect([etcd_url])
        client = await AsyncClient.connect([etcd_url])
        try:
            grant = await client.lease.grant(60)
            stream = await client.lease.keep_alive(grant.id, interval=0.3)
            await asyncio.wait_for(stream.__anext__(), 5)

            # Closing the client refuses new operations but does not stop
            # an open renewal stream: the lease stays alive.
            await client.close()
            await asyncio.sleep(MINIMUM_TTL + 1)
            state = await watcher.lease.time_to_live(grant.id)
            assert state is not None, "the renewal stopped with the client"
            await stream.aclose()
        finally:
            await client.close()
            await watcher.close()

    asyncio.run(asyncio.wait_for(scenario(), 60))


# --- The synchronous twin (4.7) ---


def test_sync_lease_matches_the_async_one(etcd_url: str) -> None:
    def scenario() -> None:
        with Client.connect([etcd_url]) as client:
            grant = client.lease.grant(60)
            assert grant.id > 0 and grant.ttl >= 60

            state = client.lease.time_to_live(grant.id)
            assert state is not None
            assert state.granted_ttl == grant.ttl

            renewal = client.lease.refresh(grant.id)
            assert renewal.id == grant.id and renewal.ttl == grant.ttl

            key = a_key()
            client.kv.put(key, b"v", lease=grant.id)
            listed = client.lease.time_to_live(grant.id, keys=True)
            assert listed is not None and listed.keys == [key]

            assert grant.id in client.lease.leases()
            client.lease.revoke(grant.id)
            assert grant.id not in client.lease.leases()
            assert client.lease.time_to_live(grant.id) is None

    scenario()


def test_sync_keep_alive_renews_while_the_main_thread_works(etcd_url: str) -> None:
    def scenario() -> None:
        watcher = Client.connect([etcd_url])
        client = Client.connect([etcd_url])
        try:
            grant = client.lease.grant(MINIMUM_TTL)
            client.kv.put(a_key(), b"v", lease=grant.id)
            stream = client.lease.keep_alive(grant.id, interval=0.3)

            # The main thread spins on the GIL longer than two TTLs: the
            # renewal does not depend on it.
            deadline = time.monotonic() + MINIMUM_TTL * 2 + 1
            spins = 0
            while time.monotonic() < deadline:
                spins += 1
            assert spins > 0
            state = watcher.lease.time_to_live(grant.id)
            assert state is not None, "the lease died while the thread was busy"

            stream.close()
            with pytest.raises(StopIteration):
                stream.__next__()
            watcher.close()
        finally:
            client.close()
            watcher.close()

    scenario()


def test_sync_next_works_under_a_busy_gil(etcd_url: str) -> None:
    def scenario() -> None:
        with Client.connect([etcd_url]) as client:
            grant = client.lease.grant(60)
            stream = client.lease.keep_alive(grant.id, interval=0.2)

            stop = threading.Event()
            iterations = [0]

            def busy() -> None:
                while not stop.is_set():
                    iterations[0] += 1

            result: dict[str, object] = {}

            def read() -> None:
                result["renewal"] = stream.__next__()

            busy_thread = threading.Thread(target=busy)
            read_thread = threading.Thread(target=read)
            busy_thread.start()
            read_thread.start()
            read_thread.join(30)
            assert not read_thread.is_alive(), "the blocked next() did not finish"
            renewal = result["renewal"]
            assert renewal.id == grant.id
            stop.set()
            busy_thread.join(5)
            assert iterations[0] > 0
            stream.close()
            client.lease.revoke(grant.id)

    scenario()


def test_sync_close_wakes_a_blocked_next(etcd_url: str) -> None:
    def scenario() -> None:
        with Client.connect([etcd_url]) as client:
            grant = client.lease.grant(60)
            # A renewal interval longer than the test: next() parks.
            stream = client.lease.keep_alive(grant.id, interval=60)

            def waiter() -> None:
                with contextlib.suppress(StopIteration):
                    stream.__next__()

            thread = threading.Thread(target=waiter)
            thread.start()
            time.sleep(0.3)  # let it block in the native call
            started = time.monotonic()
            stream.close()
            thread.join(timeout=5)
            assert not thread.is_alive(), "the blocked next() did not wake"
            assert time.monotonic() - started < 1.5
            with pytest.raises(StopIteration):
                stream.__next__()
            client.lease.revoke(grant.id)

    scenario()
