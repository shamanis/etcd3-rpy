"""KV operations against a real etcd: both clients, byte fidelity, the
lazy connect, closing and the argument checks."""

import asyncio
import threading
from uuid import uuid4

import pytest

from etcd3_rpy import (
    AsyncClient,
    Client,
    EtcdInvalidArgument,
    EtcdRuntimeError,
)

pytestmark = pytest.mark.integration


def a_key() -> bytes:
    return f"kv/{uuid4().hex}".encode()


def test_put_and_get_async(etcd_url: str) -> None:
    async def scenario() -> None:
        async with await AsyncClient.connect([etcd_url]) as client:
            key = a_key()
            response = await client.kv.put(key, b"hello")
            assert response.header.revision > 0
            assert response.header.member_id > 0

            pair = await client.kv.get(key)
            assert pair is not None
            assert pair.key == key
            assert pair.value == b"hello"
            assert pair.mod_revision >= pair.create_revision > 0
            assert pair.version == 1
            assert pair.lease == 0

            assert await client.kv.get(b"kv/" + key) is None

    asyncio.run(scenario())


def test_put_and_get_sync(etcd_url: str) -> None:
    with Client.connect([etcd_url]) as client:
        key = a_key()
        client.kv.put(key, b"sync")
        pair = client.kv.get(key)
        assert pair is not None
        assert pair.value == b"sync"
        assert pair.key == key


def test_arbitrary_bytes_survive(etcd_url: str) -> None:
    payload = bytes(range(256)) + b"\x00 tail"

    async def scenario() -> None:
        async with await AsyncClient.connect([etcd_url]) as client:
            key = a_key()
            await client.kv.put(key, payload)
            pair = await client.kv.get(key)
            assert pair is not None
            assert pair.value == payload

    asyncio.run(scenario())


def test_arbitrary_bytes_survive_sync(etcd_url: str) -> None:
    payload = b"\x00\xff\xfe binary \n\r"
    with Client.connect([etcd_url]) as client:
        key = a_key()
        client.kv.put(key, payload)
        pair = client.kv.get(key)
        assert pair is not None
        assert pair.value == payload


def test_connect_forms(etcd_url: str) -> None:
    # Both spellings work: `async with await ...` and a plain await first.
    async def scenario() -> None:
        client = await AsyncClient.connect([etcd_url])
        async with client:
            await client.kv.put(a_key(), b"x")

    asyncio.run(scenario())


def test_lazy_connect_reports_on_the_first_operation() -> None:
    # No etcd on this port: connect succeeds, the first call reports.
    from etcd3_rpy import EtcdUnavailable

    dead = "http://127.0.0.1:1"

    async def scenario() -> None:
        client = await AsyncClient.connect([dead])
        with pytest.raises(EtcdUnavailable):
            await asyncio.wait_for(client.kv.get(b"k"), 15)

    asyncio.run(asyncio.wait_for(scenario(), 30))


def test_closed_client_refuses_operations(etcd_url: str) -> None:
    client = Client.connect([etcd_url])
    client.close()
    # Closing twice is harmless.
    client.close()
    with pytest.raises(EtcdRuntimeError, match="closed"):
        client.kv.get(b"k")


def test_closed_async_client_refuses_operations(etcd_url: str) -> None:
    async def scenario() -> None:
        client = await AsyncClient.connect([etcd_url])
        await client.close()
        with pytest.raises(EtcdRuntimeError, match="closed"):
            await client.kv.get(b"k")

    asyncio.run(scenario())


def test_empty_key_is_invalid_argument(etcd_url: str) -> None:
    async def scenario() -> None:
        async with await AsyncClient.connect([etcd_url]) as client:
            with pytest.raises(EtcdInvalidArgument):
                await client.kv.put(b"", b"v")
            with pytest.raises(EtcdInvalidArgument):
                await client.kv.get(b"")

    asyncio.run(scenario())
    with Client.connect([etcd_url]) as client:
        with pytest.raises(EtcdInvalidArgument):
            client.kv.put(b"", b"v")
        with pytest.raises(EtcdInvalidArgument):
            client.kv.get(b"")


def test_empty_endpoints_are_invalid_argument() -> None:
    async def scenario() -> None:
        with pytest.raises(EtcdInvalidArgument):
            await AsyncClient.connect([])

    asyncio.run(scenario())
    with pytest.raises(EtcdInvalidArgument):
        Client.connect([])


def test_sync_client_concurrent_threads(etcd_url: str) -> None:
    # The sync client serves several Python threads at once.
    errors: list[Exception] = []

    def work(index: int) -> None:
        try:
            with Client.connect([etcd_url]) as client:
                key = f"kv/threaded/{index}".encode()
                client.kv.put(key, str(index).encode())
                pair = client.kv.get(key)
                assert pair is not None
                assert pair.value == str(index).encode()
        except Exception as err:  # noqa: BLE001 - collected for the assert
            errors.append(err)

    threads = [threading.Thread(target=work, args=(i,)) for i in range(8)]
    for thread in threads:
        thread.start()
    for thread in threads:
        thread.join(30)
    assert not errors, errors
