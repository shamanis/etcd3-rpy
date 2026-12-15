"""Gate L7: several threads, several event loops.

(a) two threads, each running its own asyncio.run cycle;
(b) two threads submitting into one shared background loop.
"""

import os

if os.environ.get("PROTOTYPE_EVENT_LOOP") == "uvloop":
    import uvloop

    uvloop.install()  # noqa: F401 - switches the default event loop policy

import asyncio
import threading

from etcd3_rpy import _native as n

# (a) one loop per thread
per_thread: dict[int, list[int]] = {}


def own_loop(idx: int) -> None:
    async def main() -> list[int]:
        return [await n.par_noop(i) for i in range(10)]

    per_thread[idx] = asyncio.run(main())


threads = [threading.Thread(target=own_loop, args=(idx,)) for idx in range(2)]
for thread in threads:
    thread.start()
for thread in threads:
    thread.join()
assert per_thread[0] == per_thread[1] == list(range(10)), per_thread

# (b) one shared loop driven in a background thread; the bridge calls run
# inside that loop, where the running loop is available
loop = asyncio.new_event_loop()
driver = threading.Thread(target=loop.run_forever, daemon=True)
driver.start()


async def do(value: int) -> int:
    return await n.par_noop(value)


futures = [asyncio.run_coroutine_threadsafe(do(i), loop) for i in range(20)]
assert [f.result(5) for f in futures] == list(range(20))
loop.call_soon_threadsafe(loop.stop)
driver.join(5)
print("l7: ok - two own loops and one shared loop, all results correct")
