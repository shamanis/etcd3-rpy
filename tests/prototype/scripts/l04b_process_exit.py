"""Gate L4b: the process exits while a call is in flight.

Delivery must not block the exit; the process terminates itself while the
call is pending.
"""

import os

if os.environ.get("PROTOTYPE_EVENT_LOOP") == "uvloop":
    import uvloop

    uvloop.install()  # noqa: F401 - switches the default event loop policy

import asyncio
import os

from etcd3_rpy import _native as n


async def main() -> None:
    asyncio.ensure_future(n.par_slow(2000, n.DropFlag()))
    await asyncio.sleep(0.05)
    os._exit(0)


asyncio.run(main())
