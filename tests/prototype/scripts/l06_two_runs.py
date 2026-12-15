"""Gate L6: two asyncio.run cycles in one process, one after another.

The bridge must capture the running loop per call, not once per process.
"""

import os

if os.environ.get("PROTOTYPE_EVENT_LOOP") == "uvloop":
    import uvloop

    uvloop.install()  # noqa: F401 - switches the default event loop policy

import asyncio

from etcd3_rpy import _native as n


async def main(run: int) -> None:
    assert await n.par_noop(run) == run
    flag = n.DropFlag()
    try:
        await asyncio.wait_for(n.par_slow(2000, flag), timeout=0.05)
    except TimeoutError:
        pass
    assert await n.par_noop(100 + run) == 100 + run


for run in range(2):
    asyncio.run(main(run))
print("l6: ok - two asyncio.run cycles, bridge works in both")
