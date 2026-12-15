"""M4 and M5: sync-wrapper scaling and the dependency footprint.

M4: the sync wrapper under 1, 8 and 32 threads, real RPCs.
M5: wheel size, and OS threads before and after the first bridge call.
"""

import asyncio
import glob
import os
import threading
import time
from uuid import uuid4

import pytest

from etcd3_rpy import _native as n

pytestmark = pytest.mark.bench

CALLS_PER_THREAD = 200


def _thread_count() -> int:
    return len(glob.glob("/proc/self/task/*"))


def test_m4_sync_concurrency(client) -> None:
    key = f"bench/m4/{uuid4().hex}".encode()

    async def prepare() -> None:
        await n.par_put(client, key, b"payload")

    asyncio.run(prepare())

    for workers in (1, 8, 32):
        errors: list[str] = []

        def worker() -> None:
            try:
                for _ in range(CALLS_PER_THREAD):
                    assert n.sync_range(client, key) == b"payload"
            except BaseException as exc:  # noqa: BLE001 - collected, not raised
                errors.append(repr(exc))

        threads = [threading.Thread(target=worker) for _ in range(workers)]
        start = time.perf_counter()
        for thread in threads:
            thread.start()
        for thread in threads:
            thread.join(120)
        seconds = time.perf_counter() - start
        total = workers * CALLS_PER_THREAD
        assert not errors, errors
        print(
            f"M4 sync x{workers} threads: {total / seconds:.0f} calls/s "
            f"({total} calls in {seconds:.1f}s)"
        )


def test_m5_footprint() -> None:
    wheels = glob.glob("target/wheels/*.whl")
    assert wheels, "no wheel in target/wheels - run make build first"
    size_mb = os.path.getsize(wheels[0]) / 1e6

    async def first_call() -> None:
        await n.par_noop(1)

    before = _thread_count()
    asyncio.run(first_call())
    after_async = _thread_count()
    n.sync_slow(1)
    after_both = _thread_count()
    print(
        f"M5 wheel {size_mb:.1f} MB; threads before {before}, "
        f"after first async call {after_async}, after first sync call {after_both}"
    )
