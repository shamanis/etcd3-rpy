"""L8 fresh: a sync client created inside the child works normally.

The parent only ever used the async runtime, so the sync runtime was never
created there and the child builds its own.
"""

import asyncio
import os
import signal

from etcd3_rpy import AsyncClient, Client

import warnings

warnings.filterwarnings(
    "ignore",
    category=DeprecationWarning,
    message=".*multi-threaded.*",
)

url = os.environ["ETCD_URL"]


async def parent_work() -> None:
    client = await AsyncClient.connect([url])
    await client.kv.put(b"l08c", b"parent")


asyncio.run(parent_work())

pid = os.fork()
if pid == 0:
    signal.alarm(10)
    try:
        with Client.connect([url]) as client:
            client.kv.put(b"l08c/child", b"works")
            pair = client.kv.get(b"l08c/child")
            assert pair is not None
            assert pair.value == b"works"
        print("l08c child: fresh sync client works", flush=True)
        os._exit(0)
    except BaseException as err:  # noqa: BLE001 - recorded by the exit code
        print(f"l08c child: failed {type(err).__name__}: {err}", flush=True)
        os._exit(1)

_, status = os.waitpid(pid, 0)
code = os.waitstatus_to_exitcode(status)
assert code == 0, f"the child exited with {code}"
print("l08c ok")
