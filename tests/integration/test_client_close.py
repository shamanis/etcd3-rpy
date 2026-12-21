"""The closing forms cross the bridge as `None`, and leaving
`async with` never swallows an exception: the bridge used to resolve
these to an empty tuple — truthy, which `async with` reads as "suppress
the exception raised inside the block"."""

import asyncio

import pytest

from etcd3_rpy import AsyncClient

pytestmark = pytest.mark.integration


def test_close_returns_none(etcd_url: str) -> None:
    async def scenario() -> None:
        client = await AsyncClient.connect([etcd_url])
        assert await client.close() is None

    asyncio.run(asyncio.wait_for(scenario(), 30))


def test_an_exception_inside_async_with_propagates(etcd_url: str) -> None:
    async def scenario() -> None:
        async with await AsyncClient.connect([etcd_url]) as client:
            assert await client.kv.get(b"nothing/here") is None
            raise ValueError("boom")

    with pytest.raises(ValueError, match="boom"):
        asyncio.run(asyncio.wait_for(scenario(), 30))


def test_stream_aclose_returns_none(etcd_url: str) -> None:
    async def scenario() -> None:
        async with await AsyncClient.connect([etcd_url]) as client:
            grant = await client.lease.grant(120)
            stream = await client.lease.keep_alive(grant.id, interval=0.5)
            await asyncio.wait_for(stream.__anext__(), 10)
            assert await stream.aclose() is None

    asyncio.run(asyncio.wait_for(scenario(), 60))
