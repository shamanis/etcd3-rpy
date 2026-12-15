"""L8 async: the child must fail fast, not hang."""

import asyncio
import os
import signal

from etcd3_rpy import AsyncClient, EtcdRuntimeError

url = os.environ["ETCD_URL"]


import warnings

warnings.filterwarnings(
    "ignore",
    category=DeprecationWarning,
    message=".*multi-threaded.*",
)

async def parent_work() -> None:
    client = await AsyncClient.connect([url])
    await client.kv.put(b"l08a", b"parent")


asyncio.run(parent_work())

pid = os.fork()
if pid == 0:  # child: the inherited runtime is dead here
    signal.alarm(5)
    try:
        async def child_work() -> None:
            client = await AsyncClient.connect([url])
            await client.kv.get(b"l08a")

        asyncio.run(child_work())
        print("l08a child: unexpectedly worked", flush=True)
        os._exit(1)
    except EtcdRuntimeError:
        print("l08a child: refused as expected", flush=True)
        os._exit(0)
    except BaseException as err:  # noqa: BLE001 - recorded by the exit code
        print(f"l08a child: wrong failure {type(err).__name__}: {err}", flush=True)
        os._exit(1)

_, status = os.waitpid(pid, 0)
code = os.waitstatus_to_exitcode(status)
assert code == 0, f"the child exited with {code}: must fail fast, not hang"
print("l08a ok")
