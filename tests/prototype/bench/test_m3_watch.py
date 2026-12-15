"""M3: watch delivery cost per scheme.

- throughput: consume 50k events produced in batches of 100 puts;
- latency: p50 and p99 from a put to the event leaving `__anext__`.
"""

import asyncio
import time
from uuid import uuid4

import pytest

from etcd3_rpy import _native as n

pytestmark = pytest.mark.bench

N_THROUGHPUT = 50_000
BATCH = 100
N_LATENCY = 1_000


async def _next(stream) -> object:
    return await asyncio.wait_for(stream.__anext__(), 60)


def test_m3_watch_throughput(client, scheme) -> None:
    key = f"bench/m3-t/{uuid4().hex}".encode()

    async def scenario() -> None:
        stream = await n.par_watch(client, key, scheme)
        start = time.perf_counter()

        async def produce() -> None:
            for chunk_start in range(0, N_THROUGHPUT, BATCH):
                puts = [
                    n.par_put(client, key, f"{i}".encode())
                    for i in range(chunk_start, chunk_start + BATCH)
                ]
                await asyncio.gather(*puts)

        producer = asyncio.ensure_future(produce())
        received = 0
        while received < N_THROUGHPUT:
            event = await _next(stream)
            assert event.value == f"{received}".encode()
            received += 1
        await producer
        seconds = time.perf_counter() - start
        print(
            f"M3 {scheme} throughput: {received / seconds:.0f} events/s "
            f"({received} events, {seconds:.1f}s)"
        )
        await stream.aclose()

    asyncio.run(scenario())


def test_m3_watch_single_event_latency(client, scheme) -> None:
    key = f"bench/m3-l/{uuid4().hex}".encode()

    async def scenario() -> None:
        stream = await n.par_watch(client, key, scheme)
        latencies: list[float] = []
        for i in range(N_LATENCY):
            start = time.perf_counter()
            await n.par_put(client, key, f"{i}".encode())
            event = await _next(stream)
            latencies.append(time.perf_counter() - start)
            assert event.value == f"{i}".encode()
        latencies.sort()
        p50 = latencies[int(0.50 * len(latencies))] * 1e3
        p99 = latencies[int(0.99 * len(latencies))] * 1e3
        print(f"M3 {scheme} latency: p50 {p50:.3f} ms, p99 {p99:.3f} ms")
        await stream.aclose()

    asyncio.run(scenario())
