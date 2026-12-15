"""L5: the interpreter exits with a live watch stream."""

import asyncio
import os

from etcd3_rpy import AsyncClient


async def main() -> None:
    client = await AsyncClient.connect([os.environ["ETCD_URL"]])
    stream = await client.watch.watch(b"l05")
    await client.kv.put(b"l05", b"x")
    event = await asyncio.wait_for(stream.__anext__(), 10)
    assert event.kv is not None
    assert event.kv.value == b"x"
    # exiting with the client and the stream alive must be clean


asyncio.run(main())
print("l05 ok")
