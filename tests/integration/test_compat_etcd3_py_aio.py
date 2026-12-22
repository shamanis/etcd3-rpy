"""The asynchronous client of the etcd3-py layer against a live etcd."""

import asyncio
from typing import Any

import pytest

from etcd3_rpy.compat import etcd3_py as etcd3
from etcd3_rpy.compat.etcd3_py.errors import ConnectionFailedError

pytestmark = pytest.mark.integration


@pytest.fixture(scope="module")
def url(etcd_url: str) -> str:
    return etcd_url


def test_the_requests_and_the_answers(url: str) -> None:
    async def go() -> Any:
        aio = etcd3.AioClient(*_host_port(url))
        async with aio:
            await aio.put("ai/a", "bar")
            r = await aio.range("ai/a")
            assert r.kvs[0].value == b"bar"
            assert r.header.revision > 0
            await aio.put("ai/a", "bra", prev_kv=True)
            put = await aio.put("ai/a", "bee")
            assert put.header.revision > 0
            deleted = await aio.delete_range("ai/a")
            assert deleted.deleted == 1
            return r.kvs[0].value

    assert asyncio.run(go()) == b"bar"


def _host_port(url: str) -> "tuple[str, int]":
    host, port = url.split("//", 1)[1].split(":")
    return host, int(port)


def test_the_transaction(url: str) -> None:
    async def go() -> Any:
        aio = etcd3.AioClient(*_host_port(url))
        async with aio:
            await aio.put("ai/t", "seed")
            r = await aio.txn(
                [{"result": "EQUAL", "target": "VALUE", "key": "ai/t", "value": "seed"}],
                [{"request_put": {"key": "ai/t", "value": "committed"}}],
                [],
            )
            return r.succeeded

    assert asyncio.run(go()) is True


def test_the_lease(url: str) -> None:
    async def go() -> Any:
        aio = etcd3.AioClient(*_host_port(url))
        async with aio:
            granted = await aio.lease_grant(30, ID=888001)
            assert granted.ID == 888001
            state = await aio.lease_time_to_live(888001)
            assert state.grantedTTL == 30
            await aio.lease_revoke(888001)

    asyncio.run(go())


def test_the_version_and_the_health(url: str) -> None:
    async def go() -> Any:
        aio = etcd3.AioClient(*_host_port(url))
        async with aio:
            version = await aio.version()
            health = await aio.health()
            return version, health

    version, health = asyncio.run(go())
    assert version.etcdserver.startswith("3.5")
    assert health == "true"


def test_the_watch_stream(url: str) -> None:
    async def go() -> Any:
        aio = etcd3.AioClient(*_host_port(url))
        async with aio:
            stream = aio.watch_create(key="ai/w")
            async with stream:
                first = await stream.__anext__()
                assert first.created is True
                await aio.put("ai/w", "v1")
                second = await stream.__anext__()
                assert second.events[0].kv.value == b"v1"
                assert second.header.revision == second.events[0].kv.mod_revision
                await aio.delete_range("ai/w")
                third = await stream.__anext__()
                assert third.events[0].type == etcd3.EventType.DELETE
            return True

    assert asyncio.run(go()) is True


def test_the_snapshot(url: str) -> None:
    async def go() -> int:
        aio = etcd3.AioClient(*_host_port(url))
        async with aio:
            return sum([len(chunk.blob) async for chunk in aio.snapshot()])

    assert asyncio.run(go()) > 0


def test_the_auth_refusal(url: str, auth_etcd_url: str) -> None:
    async def go() -> str:
        aio = etcd3.AioClient(*_host_port(auth_etcd_url))
        try:
            await aio.auth("root", "wrong")
        except etcd3.errors.ErrAuthFailed:
            return "refused"
        return "accepted"

    assert asyncio.run(go()) == "refused"


def test_the_unreachable_client(etcd_url: str) -> None:
    host, _ = _host_port(etcd_url)

    async def go() -> str:
        aio = etcd3.AioClient(host, 1)
        try:
            await aio.status()
        except ConnectionFailedError as exc:
            return str(exc)
        return "no error"

    assert asyncio.run(go()) == "etcd connection failed"


def test_the_closed_client(url: str) -> None:
    from etcd3_rpy.exceptions import EtcdRuntimeError

    async def go() -> bool:
        aio = etcd3.AioClient(*_host_port(url))
        await aio.close()
        try:
            await aio.status()
        except EtcdRuntimeError:
            return True
        return False

    assert asyncio.run(go()) is True
