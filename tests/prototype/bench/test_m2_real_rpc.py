"""M2: a real RPC (range of one key) through every path the prototype has.

- async serial: p50 and p99 of single calls;
- async gathered: operations per second;
- sync wrapper: operations per second, one thread;
- control: asyncio.run() per call, the pattern the library must never use.
"""

import asyncio
import time
from uuid import uuid4

import pytest

from etcd3_rpy import _native as n

pytestmark = pytest.mark.bench

N_SERIAL = 2_000
N_GATHER = 2_000
BATCH = 200
N_CONTROL = 100


def _percentile(sorted_values: list[float], q: float) -> float:
    return sorted_values[min(len(sorted_values) - 1, int(q * len(sorted_values)))]


def test_m2_real_rpc(client, etcd_url) -> None:
    key = f"bench/m2/{uuid4().hex}".encode()

    async def prepare() -> None:
        await n.par_put(client, key, b"payload")

    asyncio.run(prepare())

    async def serial() -> None:
        latencies: list[float] = []
        for _ in range(N_SERIAL):
            start = time.perf_counter()
            value = await n.par_range(client, key)
            latencies.append(time.perf_counter() - start)
            assert value == b"payload"
        latencies.sort()
        p50 = _percentile(latencies, 0.50) * 1e3
        p99 = _percentile(latencies, 0.99) * 1e3
        print(f"M2 par serial: p50 {p50:.3f} ms, p99 {p99:.3f} ms")

    async def gathered() -> None:
        start = time.perf_counter()
        done = 0
        for chunk in range(0, N_GATHER, BATCH):
            await asyncio.gather(
                *[n.par_range(client, key) for _ in range(chunk, chunk + BATCH)]
            )
            done += BATCH
        seconds = time.perf_counter() - start
        print(f"M2 par gather: {done / seconds:.0f} ops/s ({N_GATHER} calls)")

    async def sync_serial() -> None:
        start = time.perf_counter()
        for _ in range(N_SERIAL):
            assert n.sync_range(client, key) == b"payload"
        seconds = time.perf_counter() - start
        print(f"M2 sync: {N_SERIAL / seconds:.0f} ops/s ({N_SERIAL} calls)")

    asyncio.run(serial())
    asyncio.run(gathered())
    asyncio.run(sync_serial())

    def control() -> None:
        async def one() -> bytes | None:
            return await n.par_range(client, key)

        start = time.perf_counter()
        for _ in range(N_CONTROL):
            assert asyncio.run(one()) == b"payload"
        seconds = time.perf_counter() - start
        print(f"M2 control asyncio.run-per-call: {N_CONTROL / seconds:.0f} ops/s ({N_CONTROL} calls)")

    control()
