"""L6: one client and one stream across two asyncio.run() calls."""

import asyncio
import os

from etcd3_rpy import AsyncClient

client = None
stream = None


async def first() -> None:
    global client, stream
    client = await AsyncClient.connect([os.environ["ETCD_URL"]])
    stream = await client.watch.watch(b"l06")
    await client.kv.put(b"l06", b"one")
    event = await asyncio.wait_for(stream.__anext__(), 10)
    assert event.kv is not None
    assert event.kv.value == b"one"


async def second() -> None:
    # the same client and stream, captured by the first run
    await client.kv.put(b"l06", b"two")
    event = await asyncio.wait_for(stream.__anext__(), 10)
    assert event.kv is not None
    assert event.kv.value == b"two"
    await stream.aclose()
    await client.close()


asyncio.run(first())
asyncio.run(second())
print("l06 ok")
