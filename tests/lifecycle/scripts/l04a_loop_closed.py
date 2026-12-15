"""L4a: the event loop closes while a call is in flight.

The delivery of the still-pending future arrives on a closed loop; the
process must exit cleanly anyway (code 0, no stderr noise).
"""

import asyncio

from etcd3_rpy import _native as n


async def scenario() -> None:
    hooks = n._test_hooks
    # Keep the awaitable alive past the loop's death.
    global pending
    pending = hooks.slow(5000, hooks.DropFlag())


pending = None
asyncio.run(scenario())
print("l04a ok")
