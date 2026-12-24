"""The watch streams against a real etcd: options (prefix, range,
start_revision, prev_kv, filters), confirmed creation, revisions, the
terminal outcomes (interruption, compaction), the sync stream, and the
load and cancellation scenarios."""

import asyncio
import base64
import json
import threading
import time
import urllib.request
from uuid import uuid4

import pytest

from conftest import CLUSTER_HOST, HOST_ADDRESS
from _etcd import ETCD_IMAGE

from etcd3_rpy import (
    AsyncClient,
    EtcdAuthFailed,
    EtcdCompacted,
    EtcdWatchInterrupted,
)

from _etcd_auth import Gateway

pytestmark = pytest.mark.integration

# The flow-control-friendly way to make load: batches of concurrent puts.
BATCH = 128


def test_events_arrive_in_order(etcd_url: str) -> None:
    async def scenario() -> None:
        async with await AsyncClient.connect([etcd_url]) as client:
            key = f"watch/{uuid4().hex}".encode()
            stream = await client.watch.watch(key)
            async with stream:
                values = [f"v{i}".encode() for i in range(5)]
                for value in values:
                    await client.kv.put(key, value)
                for expected in values:
                    event = await asyncio.wait_for(stream.__anext__(), 10)
                    assert event.type == "PUT"
                    assert event.kv is not None
                    assert event.kv.value == expected

    asyncio.run(scenario())


def test_buffered_events_are_already_resolved(etcd_url: str) -> None:
    """Events buffered while nobody read come out without yielding: an
    `__anext__` under a zero timeout succeeds, that is the fast path."""

    async def scenario() -> None:
        async with await AsyncClient.connect([etcd_url]) as client:
            key = f"watch/{uuid4().hex}".encode()
            stream = await client.watch.watch(key)
            async with stream:
                await client.kv.put(key, b"buffered-1")
                await client.kv.put(key, b"buffered-2")
                await asyncio.sleep(0.3)  # let the events land in the buffer
                event = await asyncio.wait_for(stream.__anext__(), 0)
                assert event.kv is not None
                assert event.kv.value == b"buffered-1"
                event = await asyncio.wait_for(stream.__anext__(), 0)
                assert event.kv is not None
                assert event.kv.value == b"buffered-2"

    asyncio.run(scenario())


def test_aclose_stops_the_stream(etcd_url: str) -> None:
    async def scenario() -> None:
        async with await AsyncClient.connect([etcd_url]) as client:
            key = f"watch/{uuid4().hex}".encode()
            stream = await client.watch.watch(key)
            await stream.aclose()
            with pytest.raises(StopAsyncIteration):
                await asyncio.wait_for(stream.__anext__(), 5)

    asyncio.run(scenario())


def test_async_with_closes_on_exit(etcd_url: str) -> None:
    async def scenario() -> None:
        async with await AsyncClient.connect([etcd_url]) as client:
            key = f"watch/{uuid4().hex}".encode()
            stream = await client.watch.watch(key)
            async with stream:
                pass
            with pytest.raises(StopAsyncIteration):
                await asyncio.wait_for(stream.__anext__(), 5)

    asyncio.run(scenario())


def test_cancelled_wait_does_not_lose_events(etcd_url: str) -> None:
    """Cancelling `__anext__` at random moments must not lose or duplicate
    events: the two-phase wait leaves everything in the buffer.

    Concurrent puts take revisions in arbitrary order, so the delivery
    order is checked by revision; the value set proves completeness."""

    async def scenario() -> None:
        total = 500
        async with await AsyncClient.connect([etcd_url]) as client:
            key = f"watch/{uuid4().hex}".encode()
            stream = await client.watch.watch(key)
            async with stream:

                async def produce() -> None:
                    for start in range(0, total, BATCH):
                        end = min(start + BATCH, total)
                        chunk = [
                            client.kv.put(key, f"{i}".encode())
                            for i in range(start, end)
                        ]
                        await asyncio.gather(*chunk)

                producer = asyncio.create_task(produce())
                received: list[tuple[int, str]] = []
                try:
                    while len(received) < total:
                        try:
                            event = await asyncio.wait_for(
                                stream.__anext__(), timeout=0.003
                            )
                        except (TimeoutError, asyncio.TimeoutError):
                            continue
                        assert event.kv is not None
                        received.append(
                            (event.kv.mod_revision, event.kv.value.decode())
                        )
                finally:
                    await producer
                assert len(received) == total, len(received)
                revisions = [revision for revision, _ in received]
                assert revisions == sorted(revisions), "revisions must grow"
                assert len(set(revisions)) == total, "revisions must be unique"
                assert {value for _, value in received} == {str(i) for i in range(total)}

    asyncio.run(scenario())


def test_ten_thousand_puts_keep_order_and_completeness(etcd_url: str) -> None:
    """Load on one key: strictly growing revisions, no lost values, and a
    delete event from the JSON gateway carries the right shape."""

    async def scenario() -> None:
        total = 10_000
        async with await AsyncClient.connect([etcd_url]) as client:
            key = f"watch/load/{uuid4().hex}".encode()
            stream = await client.watch.watch(key)
            async with stream:

                async def produce() -> None:
                    for start in range(0, total, BATCH):
                        end = min(start + BATCH, total)
                        chunk = [
                            client.kv.put(key, f"{i}".encode())
                            for i in range(start, end)
                        ]
                        await asyncio.gather(*chunk)

                producer = asyncio.create_task(produce())
                events = []
                while len(events) < total:
                    event = await asyncio.wait_for(stream.__anext__(), 30)
                    assert event.type == "PUT"
                    assert event.kv is not None
                    assert event.prev_kv is None
                    events.append(event)
                await producer

                revisions = [event.kv.mod_revision for event in events]
                assert revisions == sorted(revisions), "revisions must grow"
                assert len(set(revisions)) == total, "revisions must be unique"
                assert {event.kv.value.decode() for event in events} == {
                    str(i) for i in range(total)
                }

                # The KV change brings no delete operation yet: delete
                # through the JSON gateway and expect a DELETE event.
                body = json.dumps({"key": base64.b64encode(key).decode()}).encode()
                request = urllib.request.Request(
                    f"{etcd_url}/v3/kv/deleterange",
                    data=body,
                    method="POST",
                )
                with urllib.request.urlopen(request, timeout=10) as response:
                    assert json.load(response) is not None

                event = await asyncio.wait_for(stream.__anext__(), 10)
                assert event.type == "DELETE"
                assert event.kv is not None
                assert event.kv.key == key
                assert event.prev_kv is None

    asyncio.run(scenario())


# --- Options: prefix, range, independence (4.1) ---


def test_prefix_stream_is_isolated(etcd_url: str) -> None:
    async def scenario() -> None:
        async with await AsyncClient.connect([etcd_url]) as client:
            prefix = f"watch/prefix/{uuid4().hex}/".encode()
            inside = prefix + b"inside"
            outside = f"watch/prefix/{uuid4().hex}-other".encode()
            stream = await client.watch.watch(prefix, prefix=True)
            async with stream:
                await client.kv.put(inside, b"yes")
                await client.kv.put(outside, b"no")
                event = await asyncio.wait_for(stream.__anext__(), 10)
                assert event.kv is not None
                assert event.kv.key == inside
                assert event.kv.value == b"yes"
                # Nothing else may arrive from outside the prefix.
                with pytest.raises(asyncio.TimeoutError):
                    await asyncio.wait_for(stream.__anext__(), 1)

    asyncio.run(scenario())


def test_range_stream_is_isolated(etcd_url: str) -> None:
    async def scenario() -> None:
        base = f"watch/range/{uuid4().hex}".encode()
        async with await AsyncClient.connect([etcd_url]) as client:
            stream = await client.watch.watch(base + b"a", range_end=base + b"m")
            async with stream:
                await client.kv.put(base + b"a1", b"in")
                await client.kv.put(base + b"z9", b"out")
                event = await asyncio.wait_for(stream.__anext__(), 10)
                assert event.kv is not None
                assert event.kv.key == base + b"a1"
                with pytest.raises(asyncio.TimeoutError):
                    await asyncio.wait_for(stream.__anext__(), 1)

    asyncio.run(scenario())


def test_two_streams_are_independent(etcd_url: str) -> None:
    async def scenario() -> None:
        key_a = f"watch/indep/{uuid4().hex}-a".encode()
        key_b = f"watch/indep/{uuid4().hex}-b".encode()
        async with await AsyncClient.connect([etcd_url]) as client:
            stream_a = await client.watch.watch(key_a)
            stream_b = await client.watch.watch(key_b)
            async with stream_a, stream_b:
                await client.kv.put(key_a, b"a1")
                event = await asyncio.wait_for(stream_a.__anext__(), 10)
                assert event.kv is not None and event.kv.value == b"a1"
                # Closing one stream must not touch the other.
                await stream_a.aclose()
                await client.kv.put(key_b, b"b1")
                event = await asyncio.wait_for(stream_b.__anext__(), 10)
                assert event.kv is not None and event.kv.value == b"b1"

    asyncio.run(scenario())


def test_invalid_watch_options_are_rejected(etcd_url: str) -> None:
    async def scenario() -> None:
        from etcd3_rpy import EtcdInvalidArgument

        async with await AsyncClient.connect([etcd_url]) as client:
            key = f"watch/opts/{uuid4().hex}".encode()
            with pytest.raises(EtcdInvalidArgument):
                await client.watch.watch(key, range_end=key, prefix=True)
            with pytest.raises(EtcdInvalidArgument):
                await client.watch.watch(key, range_end=key)
            with pytest.raises(EtcdInvalidArgument):
                await client.watch.watch(key, start_revision=0)

    asyncio.run(scenario())


# --- Options: prev_kv and server-side filters (4.2) ---


def delete_via_gateway(etcd_url: str, key: bytes) -> None:
    """The KV sub-API has no delete yet: delete through the JSON gateway."""
    body = json.dumps({"key": base64.b64encode(key).decode()}).encode()
    request = urllib.request.Request(
        f"{etcd_url}/v3/kv/deleterange", data=body, method="POST"
    )
    with urllib.request.urlopen(request, timeout=10) as response:
        assert json.load(response) is not None


def test_prev_kv_on_put_and_delete(etcd_url: str) -> None:
    async def scenario() -> None:
        key = f"watch/prevkv/{uuid4().hex}".encode()
        async with await AsyncClient.connect([etcd_url]) as client:
            stream = await client.watch.watch(key, prev_kv=True)
            async with stream:
                await client.kv.put(key, b"first")
                await client.kv.put(key, b"second")
                event = await asyncio.wait_for(stream.__anext__(), 10)
                assert event.kv is not None and event.kv.value == b"first"
                event = await asyncio.wait_for(stream.__anext__(), 10)
                assert event.kv is not None and event.kv.value == b"second"
                assert event.prev_kv is not None and event.prev_kv.value == b"first"

                delete_via_gateway(etcd_url, key)
                event = await asyncio.wait_for(stream.__anext__(), 10)
                assert event.type == "DELETE"
                assert event.prev_kv is not None and event.prev_kv.value == b"second"

    asyncio.run(scenario())


def test_no_put_filter(etcd_url: str) -> None:
    async def scenario() -> None:
        key = f"watch/filter/{uuid4().hex}".encode()
        async with await AsyncClient.connect([etcd_url]) as client:
            stream = await client.watch.watch(key, no_put=True)
            async with stream:
                await client.kv.put(key, b"v")
                delete_via_gateway(etcd_url, key)
                event = await asyncio.wait_for(stream.__anext__(), 10)
                assert event.type == "DELETE"
                with pytest.raises(asyncio.TimeoutError):
                    await asyncio.wait_for(stream.__anext__(), 1)

    asyncio.run(scenario())


def test_no_delete_filter(etcd_url: str) -> None:
    async def scenario() -> None:
        key = f"watch/filter/{uuid4().hex}".encode()
        async with await AsyncClient.connect([etcd_url]) as client:
            stream = await client.watch.watch(key, no_delete=True)
            async with stream:
                await client.kv.put(key, b"v")
                event = await asyncio.wait_for(stream.__anext__(), 10)
                assert event.type == "PUT"
                delete_via_gateway(etcd_url, key)
                with pytest.raises(asyncio.TimeoutError):
                    await asyncio.wait_for(stream.__anext__(), 1)

    asyncio.run(scenario())


# --- start_revision, revisions, confirmation, compaction (4.3) ---


def test_start_revision_replays_history(etcd_url: str) -> None:
    async def scenario() -> None:
        key = f"watch/replay/{uuid4().hex}".encode()
        async with await AsyncClient.connect([etcd_url]) as client:
            await client.kv.put(key, b"1")
            second = await client.kv.put(key, b"2")
            start = second.header.revision
            await client.kv.put(key, b"3")

            stream = await client.watch.watch(key, start_revision=start)
            async with stream:
                values = []
                for _ in range(2):
                    event = await asyncio.wait_for(stream.__anext__(), 10)
                    assert event.kv is not None
                    values.append(event.kv.value.decode())
                assert values == ["2", "3"], values

    asyncio.run(scenario())


def test_without_start_revision_no_past_events(etcd_url: str) -> None:
    async def scenario() -> None:
        key = f"watch/nopast/{uuid4().hex}".encode()
        async with await AsyncClient.connect([etcd_url]) as client:
            await client.kv.put(key, b"past")
            stream = await client.watch.watch(key)
            async with stream:
                with pytest.raises(asyncio.TimeoutError):
                    await asyncio.wait_for(stream.__anext__(), 1)

    asyncio.run(scenario())


def test_stream_revisions(etcd_url: str) -> None:
    async def scenario() -> None:
        key = f"watch/revs/{uuid4().hex}".encode()
        async with await AsyncClient.connect([etcd_url]) as client:
            last = await client.kv.put(key, b"before")
            stream = await client.watch.watch(key)
            async with stream:
                # Created from "now": current through the last change.
                assert stream.revision >= last.header.revision
                assert stream.resume_revision == stream.revision + 1
                await client.kv.put(key, b"after")
                event = await asyncio.wait_for(stream.__anext__(), 10)
                assert event.kv is not None
                assert stream.revision >= event.kv.mod_revision

    asyncio.run(scenario())


def test_watch_is_confirmed_by_etcd(etcd_url: str) -> None:
    """A put right after `watch` must reach the stream: the watcher is
    confirmed before the call returns. Thirty rounds against the race."""

    async def scenario() -> None:
        key = f"watch/confirm/{uuid4().hex}".encode()
        async with await AsyncClient.connect([etcd_url]) as client:
            for i in range(30):
                stream = await client.watch.watch(key)
                async with stream:
                    await client.kv.put(key, str(i).encode())
                    event = await asyncio.wait_for(stream.__anext__(), 10)
                    assert event.kv is not None
                    assert event.kv.value == str(i).encode()

    asyncio.run(scenario())


def compact_through_gateway(etcd_url: str, revision: int) -> None:
    body = json.dumps({"revision": str(revision), "physical": True}).encode()
    request = urllib.request.Request(
        f"{etcd_url}/v3/kv/compaction", data=body, method="POST"
    )
    with urllib.request.urlopen(request, timeout=10) as response:
        assert json.load(response) is not None


def test_compaction_at_creation(etcd_url: str) -> None:
    async def scenario() -> None:
        key = f"watch/compact/{uuid4().hex}".encode()
        async with await AsyncClient.connect([etcd_url]) as client:
            first = await client.kv.put(key, b"old")
            second = await client.kv.put(key, b"new")
            # Compaction keeps the given revision itself, so watching from
            # an older one is what gets cancelled.
            compact_through_gateway(etcd_url, second.header.revision)

            # etcd 3.5 confirms the watcher first and cancels it right
            # after: the compaction error surfaces as the first outcome of
            # the stream, before any event, and sticks.
            stream = await client.watch.watch(key, start_revision=first.header.revision)
            with pytest.raises(EtcdCompacted) as info:
                await asyncio.wait_for(stream.__anext__(), 10)
            assert info.value.compact_revision >= second.header.revision
            with pytest.raises(EtcdCompacted):
                await asyncio.wait_for(stream.__anext__(), 2)

    asyncio.run(scenario())


# --- Interruption and resume on a stop/restart of etcd (4.4) ---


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


def test_interruption_and_resume(etcd_url: str) -> None:
    """Stopping etcd mid-watch interrupts the stream with a resume point;
    the outcome sticks; a fresh watch from it misses nothing."""
    import contextlib

    etcd = run_own_etcd(22381)
    url = "http://%s:22381" % HOST_ADDRESS

    async def scenario() -> None:
        from etcd3_rpy import Client

        await wait_healthy(url)
        client = await AsyncClient.connect([url])
        key = "watch/cut/one".encode()
        try:
            # No `async with` here: the stream must stay open across the
            # restart to prove it never comes back on its own.
            stream = await client.watch.watch(key)
            try:
                await client.kv.put(key, b"1")
                event = await asyncio.wait_for(stream.__anext__(), 15)
                assert event.kv is not None
                await client.kv.put(key, b"2")
                event = await asyncio.wait_for(stream.__anext__(), 15)
                delivered_through = event.kv.mod_revision if event.kv else 0

                etcd.stop(timeout=5)
                started = time.monotonic()
                with pytest.raises(EtcdWatchInterrupted) as info:
                    await asyncio.wait_for(stream.__anext__(), 15)
                assert time.monotonic() - started < 15
                assert info.value.resume_revision == delivered_through + 1

                # The outcome sticks: the re-check repeats it at once.
                started = time.monotonic()
                with pytest.raises(EtcdWatchInterrupted) as again:
                    await asyncio.wait_for(stream.__anext__(), 2)
                assert time.monotonic() - started < 2
                assert again.value.resume_revision == info.value.resume_revision

                etcd.start()
                await wait_healthy(url)

                # The interrupted stream stays dead even with etcd back.
                await client.kv.put(key, b"3")
                with pytest.raises(EtcdWatchInterrupted):
                    await asyncio.wait_for(stream.__anext__(), 2)
            finally:
                await stream.aclose()

            # The resume delivers exactly what was missed, once.
            revision = info.value.resume_revision
            resumed = await client.watch.watch(key, start_revision=revision)
            async with resumed:
                await client.kv.put(key, b"4")
                seen = []
                while len(seen) < 2:
                    event = await asyncio.wait_for(resumed.__anext__(), 15)
                    assert event.kv is not None
                    seen.append(event.kv.value.decode())
                assert seen == ["3", "4"], seen
            await client.close()

            # The sync stream reports the same interruption.
            sync_client = Client.connect([url])
            sync_stream = sync_client.watch.watch(key)
            etcd.stop(timeout=5)
            started = time.monotonic()
            with pytest.raises(EtcdWatchInterrupted):
                sync_stream.__next__()
            assert time.monotonic() - started < 15
            sync_stream.close()
            sync_client.close()
        finally:
            with contextlib.suppress(Exception):
                etcd.remove(force=True)

    asyncio.run(asyncio.wait_for(scenario(), 240))


# --- The synchronous stream (4.5) ---


def test_sync_stream_iterates_while_python_runs(etcd_url: str) -> None:
    """`next()` blocks with the GIL released: a second thread keeps
    running and its puts reach the blocked iteration."""

    def scenario() -> None:
        from etcd3_rpy import Client

        with Client.connect([etcd_url]) as client:
            key = f"watch/sync/{uuid4().hex}".encode()
            stream = client.watch.watch(key)
            made_progress = threading.Event()

            def produce() -> None:
                # Proves the GIL is free while the main thread is blocked
                # in next(): without that this thread never runs.
                made_progress.set()
                for i in range(5):
                    client.kv.put(key, str(i).encode())
                    time.sleep(0.05)

            producer = threading.Thread(target=produce)
            producer.start()
            assert made_progress.wait(5)
            events = []
            for event in stream:
                assert event.kv is not None
                events.append(event.kv.value.decode())
                if len(events) == 5:
                    break
            producer.join()
            assert events == [str(i) for i in range(5)], events
            stream.close()

    scenario()


def test_sync_close_wakes_blocked_next(etcd_url: str) -> None:
    def scenario() -> None:
        from etcd3_rpy import Client

        with Client.connect([etcd_url]) as client:
            key = f"watch/syncclose/{uuid4().hex}".encode()
            stream = client.watch.watch(key)
            blocked = threading.Event()

            def wait_forever() -> None:
                blocked.set()
                try:
                    stream.__next__()
                except StopIteration:
                    pass

            waiter = threading.Thread(target=wait_forever)
            waiter.start()
            assert blocked.wait(5)
            time.sleep(0.3)  # let it block in the native call
            started = time.monotonic()
            stream.close()
            waiter.join(timeout=5)
            assert not waiter.is_alive(), "the blocked next() did not wake"
            assert time.monotonic() - started < 1.5
            with pytest.raises(StopIteration):
                stream.__next__()

    scenario()


def test_sync_with_block_and_stop_iteration(etcd_url: str) -> None:
    def scenario() -> None:
        from etcd3_rpy import Client

        with Client.connect([etcd_url]) as client:
            key = f"watch/syncwith/{uuid4().hex}".encode()
            with client.watch.watch(key) as stream:
                client.kv.put(key, b"v")
                event = stream.__next__()
                assert event.kv is not None and event.kv.value == b"v"
            with pytest.raises(StopIteration):
                stream.__next__()

    scenario()

# --- A watch refused by access control (auth change, 2.3): the refusal is
# --- the error of the `watch` call itself, never a silent stream. The
# --- permission-denied refusal of a credentialed user is covered by the
# --- auth token tests, which can connect with credentials.


def test_watch_without_credentials_fails_the_call(auth_etcd_url: str) -> None:
    """A client without credentials cannot create a watcher: etcd refuses
    the creation in-band, and the refusal must raise in the call."""
    async def scenario() -> None:
        async with await AsyncClient.connect([auth_etcd_url]) as client:
            with pytest.raises(EtcdAuthFailed) as excinfo:
                await client.watch.watch(b"w/x")
            assert excinfo.value.code == "INVALID_ARGUMENT"

    asyncio.run(scenario())

def test_watch_denied_by_permissions_fails_the_call(auth_etcd_url: str) -> None:
    """bob reads only under `r/`: his watch on `w/x` is refused in-band and
    must raise in the call; his watch on `r/x` works and delivers."""

    async def scenario() -> None:
        gateway = Gateway(auth_etcd_url)
        async with await AsyncClient.connect(
            [auth_etcd_url], user="bob", password="bobpw"
        ) as bob:
            with pytest.raises(EtcdAuthFailed) as excinfo:
                await bob.watch.watch(b"w/x")
            assert excinfo.value.code == "PERMISSION_DENIED"

            # A key under bob's own readable prefix, written by root.
            key = f"r/test/{uuid4().hex}".encode()
            stream = await bob.watch.watch(key)
            async with stream:
                assert gateway.put(key, b"v")[0]
                event = await stream.__anext__()
                assert event.kv is not None and event.kv.value == b"v"

    asyncio.run(scenario())
