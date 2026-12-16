"""L13: the interpreter exits with a live keep-alive stream, async and sync."""

import asyncio
import os

from etcd3_rpy import AsyncClient, Client


async def async_part(url: str) -> None:
    client = await AsyncClient.connect([url])
    grant = await client.lease.grant(60)
    stream = await client.lease.keep_alive(grant.id, interval=0.5)
    renewal = await asyncio.wait_for(stream.__anext__(), 10)
    assert renewal.id == grant.id
    # exiting with the client and the stream alive must be clean


def sync_part(url: str) -> None:
    client = Client.connect([url])
    grant = client.lease.grant(60)
    stream = client.lease.keep_alive(grant.id, interval=0.5)
    renewal = stream.__next__()
    assert renewal.id == grant.id
    # exiting with the stream alive must be clean


async def main() -> None:
    url = os.environ["ETCD_URL"]
    await async_part(url)
    sync_part(url)


asyncio.run(main())
print("l13 ok")
