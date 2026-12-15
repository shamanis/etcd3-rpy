"""Watch tests against etcd: order, cancellation, closing, load, reuse.

Every scenario runs with an outer timeout so a hang fails the test instead
of stalling the run.
"""

import asyncio
import os
import threading
from contextlib import suppress
from uuid import uuid4

import pytest

from etcd3_rpy import _native as n

pytestmark = pytest.mark.integration

SCENARIO_TIMEOUT = 60


async def run_scenario(scenario, *args) -> object:
    return await asyncio.wait_for(scenario(*args), SCENARIO_TIMEOUT)


async def next_with_timeout(stream, seconds: float = 10):
    return await asyncio.wait_for(stream.__anext__(), seconds)


def test_watch_delivers_events_in_order(client, scheme) -> None:
    key = f"proto/order/{uuid4().hex}".encode()

    async def scenario() -> None:
        stream = await n.par_watch(client, key, scheme)
        for i in range(100):
            await n.par_put(client, key, f"v{i}".encode())
        received = [await next_with_timeout(stream) for _ in range(100)]
        assert [event.value for event in received] == [
            f"v{i}".encode() for i in range(100)
        ]
        await stream.aclose()

    asyncio.run(run_scenario(scenario))


def test_l02_cancelled_anext_keeps_stream_alive(client, scheme) -> None:
    key = f"proto/l2/{uuid4().hex}".encode()

    async def scenario() -> None:
        stream = await n.par_watch(client, key, scheme)
        task = asyncio.ensure_future(stream.__anext__())
        await asyncio.sleep(0.05)
        task.cancel()
        with suppress(asyncio.CancelledError):
            await task
        # events put after the cancelled wait must arrive, none lost
        for i in range(5):
            await n.par_put(client, key, f"c{i}".encode())
        received = [await next_with_timeout(stream) for _ in range(5)]
        assert [event.value for event in received] == [
            f"c{i}".encode() for i in range(5)
        ]
        await stream.aclose()

    asyncio.run(run_scenario(scenario))


def test_l03_closed_stream_ends(client, scheme) -> None:
    key = f"proto/l3/{uuid4().hex}".encode()

    async def scenario() -> None:
        stream = await n.par_watch(client, key, scheme)
        await stream.aclose()
        try:
            await next_with_timeout(stream, 5)
        except StopAsyncIteration:
            pass
        else:
            raise AssertionError("the stream must end after aclose")

    asyncio.run(run_scenario(scenario))


def test_w2_keeps_order_and_loses_nothing_under_load(client, scheme) -> None:
    key = f"proto/load/{uuid4().hex}".encode()

    async def scenario() -> None:
        stream = await n.par_watch(client, key, scheme)

        async def produce() -> None:
            for i in range(10_000):
                await n.par_put(client, key, i.to_bytes(8, "big"))

        async def consume() -> list[int]:
            got: list[int] = []
            while len(got) < 10_000:
                event = await next_with_timeout(stream, 30)
                got.append(int.from_bytes(event.value, "big"))
            return got

        producer = asyncio.ensure_future(produce())
        received = await consume()
        await producer
        assert received == list(range(10_000))
        await stream.aclose()

    asyncio.run(run_scenario(scenario))


def test_l06_watch_reused_in_second_loop(client, scheme) -> None:
    key = f"proto/l6/{uuid4().hex}".encode()

    async def first_run() -> object:
        stream = await n.par_watch(client, key, scheme)
        await n.par_put(client, key, b"a")
        event = await next_with_timeout(stream)
        assert event.value == b"a"
        return stream

    async def second_run(stream) -> None:
        await n.par_put(client, key, b"b")
        event = await next_with_timeout(stream)
        assert event.value == b"b"
        await stream.aclose()

    stream = asyncio.run(run_scenario(first_run))
    asyncio.run(run_scenario(second_run, stream))


def test_l07_shared_client_across_threads_and_loops(client, etcd_url) -> None:
    key = f"proto/l7/{uuid4().hex}".encode()

    async def put_once() -> None:
        await n.par_put(client, key, b"v")

    asyncio.run(run_scenario(put_once))

    results: dict[int, bytes | None] = {}

    def thread_main(idx: int) -> None:
        async def one_loop() -> bytes | None:
            return await asyncio.wait_for(n.par_range(client, key), 10)

        results[idx] = asyncio.run(one_loop())

    threads = [threading.Thread(target=thread_main, args=(idx,)) for idx in range(2)]
    for thread in threads:
        thread.start()
    for thread in threads:
        thread.join(30)
    assert results[0] == results[1] == b"v", results

    # the same shared client through the sync wrapper on another thread
    def sync_thread() -> None:
        results["sync"] = n.sync_range(client, key)

    syncer = threading.Thread(target=sync_thread)
    syncer.start()
    syncer.join(30)
    assert results["sync"] == b"v", results

    # a connection opened on the async runtime, called through the sync
    # wrapper: the pairing the next change is most likely to ship

    async def open_async() -> object:
        return await n.par_connect([etcd_url])

    async_client = asyncio.run(run_scenario(open_async))

    def sync_async_thread() -> None:
        results["sync_async"] = n.sync_range(async_client, key)

    mixer = threading.Thread(target=sync_async_thread)
    mixer.start()
    mixer.join(30)
    assert results["sync_async"] == b"v", results


def test_l05_interpreter_exit_with_live_watch(run_gate, scheme, etcd_url) -> None:
    result = run_gate(
        "l05_exit_with_watch.py",
        env={"WATCH_SCHEME": scheme, "ETCD_URL": etcd_url},
    )
    assert result.returncode == 0, f"stdout:\n{result.stdout}\nstderr:\n{result.stderr}"
    if result.stderr.strip():
        print(f"[cosmetic] l5 stderr:\n{result.stderr}")
    else:
        print("[passed] l5: interpreter exited cleanly with a live watch")


def test_l06_watch_script_two_cycles(run_gate, scheme, etcd_url) -> None:
    result = run_gate(
        "l06_watch_second_loop.py",
        env={"WATCH_SCHEME": scheme, "ETCD_URL": etcd_url},
    )
    assert result.returncode == 0, f"stdout:\n{result.stdout}\nstderr:\n{result.stderr}"
    assert result.stderr.strip() == "", f"unexpected stderr:\n{result.stderr}"
