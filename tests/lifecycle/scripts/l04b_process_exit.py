"""L4b: the process exits while a call is in flight."""

import asyncio
import os

from etcd3_rpy import _native as n


async def scenario() -> None:
    hooks = n._test_hooks
    asyncio.ensure_future(hooks.slow(5000, hooks.DropFlag()))


asyncio.run(scenario())
# A hard exit with a call in flight; any crash in the runtime teardown
# would show up as a nonzero code or stderr noise.
os._exit(0)
