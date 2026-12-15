"""Gate L5: the interpreter exits while a watch is alive.

The process must terminate within the runner timeout with exit code 0 and
an empty stderr; the reader task and the runtime are alive at exit.
"""

import asyncio
import os

from etcd3_rpy import _native as n


async def main() -> None:
    client = await n.par_connect([os.environ["ETCD_URL"]])
    key = f"proto-l5/{os.getpid()}".encode()
    stream = await n.par_watch(client, key, os.environ["WATCH_SCHEME"])
    await n.par_put(client, key, b"x")
    event = await asyncio.wait_for(stream.__anext__(), 5)
    assert event.value == b"x"
    print("l5: watch is live, interpreter finalizing now")
    # return and let the interpreter exit with the stream and runtime alive


asyncio.run(main())
