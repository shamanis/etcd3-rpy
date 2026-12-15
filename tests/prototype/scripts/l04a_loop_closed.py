"""Gate L4a: the event loop is closed while a call is in flight.

The process must exit cleanly; anything printed to stderr counts as
cosmetic, not as a blocker.
"""

import os

if os.environ.get("PROTOTYPE_EVENT_LOOP") == "uvloop":
    import uvloop

    uvloop.install()  # noqa: F401 - switches the default event loop policy

import asyncio

from etcd3_rpy import _native as n

loop = asyncio.new_event_loop()


async def in_flight() -> None:
    await n.par_slow(3000, n.DropFlag())


task = loop.create_task(in_flight())
loop.run_until_complete(asyncio.sleep(0.05))
loop.close()
print("l4a: exited with a call in flight and a closed loop")
