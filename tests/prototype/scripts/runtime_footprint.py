"""M5 in a fresh process: OS threads before and after the first calls."""

import asyncio
import glob

from etcd3_rpy import _native as n


def thread_count() -> int:
    return len(glob.glob("/proc/self/task/*"))


async def first_async() -> None:
    await n.par_noop(1)


before = thread_count()
asyncio.run(first_async())
after_async = thread_count()
n.sync_slow(1)
after_sync = thread_count()
print(
    f"M5 fresh process: threads before {before}, "
    f"after first async call {after_async}, after first sync call {after_sync}"
)
