"""Free-threaded stress: eight async loops and four sync threads, one
shared client.

Runs only on a free-threaded interpreter with the GIL disabled; on the
regular builds the module import already fails the guard, so the run
skips itself.
"""

import asyncio
import os
import sys
import threading

import pytest

from etcd3_rpy import _native as n

pytestmark = [
    pytest.mark.integration,
    pytest.mark.skipif(
        not hasattr(sys, "_is_gil_enabled") or sys._is_gil_enabled(),
        reason="needs a free-threaded interpreter with the GIL disabled",
    ),
]


def test_stress_shared_client_many_threads(client) -> None:
    key = f"proto/314t/{os.getpid()}".encode()
    n.sync_put(client, key, b"v")
    results: dict[str, list[bytes]] = {}

    async def one(i: int) -> bytes:
        return await asyncio.wait_for(n.par_range(client, key), 10)

    def async_worker(idx: int) -> None:
        async def run_all() -> list[bytes]:
            return [await one(i) for i in range(20)]

        results[f"async-{idx}"] = asyncio.run(run_all())

    def sync_worker(idx: int) -> None:
        results[f"sync-{idx}"] = [n.sync_range(client, key) for _ in range(20)]

    threads = [threading.Thread(target=async_worker, args=(i,)) for i in range(8)]
    threads += [threading.Thread(target=sync_worker, args=(i,)) for i in range(4)]
    for thread in threads:
        thread.start()
    for thread in threads:
        thread.join(120)
    assert all(not thread.is_alive() for thread in threads), "a worker hung"
    assert len(results) == 12, results.keys()
    assert all(values == [b"v"] * 20 for values in results.values()), {
        key_: values[:2] for key_, values in results.items()
    }
    print(
        f"314t stress ok: 8 async loops + 4 sync threads on one client, "
        f"gil_enabled={sys._is_gil_enabled()}"
    )
