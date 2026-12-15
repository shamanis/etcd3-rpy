"""L7: two threads, two loops; own clients and one shared client."""

import asyncio
import os
import threading

from etcd3_rpy import AsyncClient

url = os.environ["ETCD_URL"]
shared = None
errors = []


async def start_shared() -> None:
    global shared
    shared = await AsyncClient.connect([url])


asyncio.run(start_shared())


def own_work() -> None:
    async def run() -> None:
        async with await AsyncClient.connect([url]) as client:
            await client.kv.put(b"l07/own", b"x")
            assert await client.kv.get(b"l07/own") is not None

    try:
        asyncio.run(run())
    except BaseException as err:  # noqa: BLE001 - collected for the assert
        errors.append(err)


def shared_work(index: int) -> None:
    async def run() -> None:
        for step in range(20):
            key = f"l07/shared/{index}/{step}".encode()
            await shared.kv.put(key, b"v")
            assert await shared.kv.get(key) is not None

    try:
        asyncio.run(run())
    except BaseException as err:  # noqa: BLE001 - collected for the assert
        errors.append(err)


threads = [
    threading.Thread(target=own_work),
    threading.Thread(target=shared_work, args=(1,)),
    threading.Thread(target=shared_work, args=(2,)),
]
for thread in threads:
    thread.start()
for thread in threads:
    thread.join(60)
assert not errors, errors
print("l07 ok")
