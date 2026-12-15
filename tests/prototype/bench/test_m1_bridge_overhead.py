"""M1: the floor cost of one bridge crossing, no network.

Serial and gathered crossings, each also measured with a pure-Python
spinner thread competing for the GIL (the contention case).
"""

import asyncio
import threading
import time

import pytest

from etcd3_rpy import _native as n

pytestmark = pytest.mark.bench

N_CALLS = 20_000
BATCH = 500


def _us_per_call(seconds: float, calls: int) -> float:
    return seconds / calls * 1e6


async def _serial(calls: int) -> float:
    start = time.perf_counter()
    for i in range(calls):
        await n.par_noop(i)
    return time.perf_counter() - start


async def _gathered(calls: int, batch: int) -> float:
    start = time.perf_counter()
    for chunk_start in range(0, calls, batch):
        await asyncio.gather(
            *[n.par_noop(i) for i in range(chunk_start, chunk_start + batch)]
        )
    return time.perf_counter() - start


async def _measure(label: str, calls: int = N_CALLS) -> None:
    serial = _us_per_call(await _serial(calls), calls)
    gathered = _us_per_call(await _gathered(calls, BATCH), calls)
    print(f"M1 {label}: serial {serial:.2f} us/call, gather {gathered:.2f} us/call")


def test_m1_bridge_overhead() -> None:
    asyncio.run(_measure("plain"))
    # a pure-Python spinner holds the GIL most of the time: deliveries
    # from the runtime threads must queue behind it
    stop = threading.Event()

    def spin() -> None:
        while not stop.is_set():
            pass

    spinner = threading.Thread(target=spin)
    spinner.start()
    try:
        asyncio.run(_measure("with-gil-spinner"))
    finally:
        stop.set()
        spinner.join(5)
