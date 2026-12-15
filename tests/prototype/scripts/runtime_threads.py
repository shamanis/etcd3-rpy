"""Runtime thread names: lazy creation and no stock tokio-worker names."""

import asyncio
import glob

from etcd3_rpy import _native as n


def thread_names() -> set[str]:
    return {open(path).read().strip() for path in glob.glob("/proc/self/task/*/comm")}


before = thread_names()
assert not any(name.startswith("etcd3-rpy-") for name in before), before


async def first_call() -> int:
    # the bridge call must happen inside a running loop: future_into_py
    # captures the running loop at call time
    return await n.par_noop(1)


asyncio.run(first_call())  # first bridge call creates the async runtime
after_async = thread_names()
assert "etcd3-rpy-async" in after_async, after_async
assert "etcd3-rpy-sync" not in after_async, after_async

n.sync_slow(5)  # first sync call creates the sync runtime
after_sync = thread_names()
assert "etcd3-rpy-sync" in after_sync, after_sync
assert not any(name == "tokio-runtime-worker" for name in after_sync), after_sync
print("runtime threads ok:", sorted(name for name in after_sync if "etcd3-rpy" in name))
