"""The watch stream against a real etcd: ordering, the buffered fast path,
closing, cancellation stress, load, and delete events."""

import asyncio
import base64
import json
import urllib.request
from uuid import uuid4

import pytest

from etcd3_rpy import AsyncClient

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
