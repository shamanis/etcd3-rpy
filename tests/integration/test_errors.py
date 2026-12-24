"""Error classes against a real etcd: unreachable, status errors with
code and message, category separation, and a restart of etcd."""

import asyncio
import contextlib
from uuid import uuid4

import pytest

from conftest import CLUSTER_HOST, HOST_ADDRESS
from _etcd import ETCD_IMAGE

from etcd3_rpy import (
    AsyncClient,
    Client,
    EtcdRequestError,
    EtcdUnavailable,
)

pytestmark = pytest.mark.integration

DEAD = "http://127.0.0.1:1"


def test_dead_endpoint_is_unavailable_async() -> None:
    async def scenario() -> None:
        client = await AsyncClient.connect([DEAD])
        with pytest.raises(EtcdUnavailable):
            await asyncio.wait_for(client.kv.get(b"k"), 15)

    asyncio.run(asyncio.wait_for(scenario(), 30))


def test_dead_endpoint_is_unavailable_sync() -> None:
    client = Client.connect([DEAD])
    with pytest.raises(EtcdUnavailable):
        client.kv.get(b"k")


def test_too_large_request_is_a_status_error(etcd_url: str) -> None:
    async def scenario() -> None:
        async with await AsyncClient.connect([etcd_url]) as client:
            key = f"errors/{uuid4().hex}".encode()
            with pytest.raises(EtcdRequestError) as info:
                await client.kv.put(key, b"x" * (2 * 1024 * 1024))
            assert info.value.code == "RESOURCE_EXHAUSTED"
            assert info.value.message
            assert "RESOURCE_EXHAUSTED" in str(info.value)

    asyncio.run(scenario())


def test_network_handler_does_not_catch_status_errors(etcd_url: str) -> None:
    async def scenario() -> None:
        async with await AsyncClient.connect([etcd_url]) as client:
            key = f"errors/{uuid4().hex}".encode()
            caught: str | None = None
            try:
                await client.kv.put(key, b"x" * (2 * 1024 * 1024))
            except EtcdUnavailable:
                caught = "unavailable"
            except EtcdRequestError:
                caught = "request"
            assert caught == "request", caught

    asyncio.run(scenario())


def test_sync_status_error_carries_code(etcd_url: str) -> None:
    with Client.connect([etcd_url]) as client:
        with pytest.raises(EtcdRequestError) as info:
            client.kv.put(f"errors/{uuid4().hex}".encode(), b"x" * (2 * 1024 * 1024))
        assert info.value.code == "RESOURCE_EXHAUSTED"


def test_client_survives_etcd_restart() -> None:
    """`connect` is lazy: after etcd comes back the same client works
    without being recreated.

    Testcontainers removes a container on `stop`, so the restart runs on a
    docker-managed container that survives the stop. The container keeps
    its host port across the restart, so the client endpoint stays valid.
    """
    import urllib.request

    import docker

    api = docker.from_env()
    # A fixed host port: docker reassigns random mappings on restart, and
    # the whole point is that the client endpoint stays valid.
    etcd = api.containers.run(
        ETCD_IMAGE,
        command=(
            "etcd --listen-client-urls http://0.0.0.0:2379 "
            "--advertise-client-urls http://127.0.0.1:2379 "
            "--listen-peer-urls http://0.0.0.0:2380 "
            "--initial-advertise-peer-urls http://0.0.0.0:2380 "
            "--initial-cluster default=http://0.0.0.0:2380"
        ),
        detach=True,
        auto_remove=False,
        ports={"2379/tcp": ("0.0.0.0", 22379)},
    )
    url = "http://%s:22379" % HOST_ADDRESS

    def healthy() -> bool:
        try:
            with urllib.request.urlopen(f"{url}/health", timeout=2) as response:
                return b"true" in response.read()
        except Exception:  # noqa: BLE001 - any failure means "not yet"
            return False

    async def wait_healthy() -> None:
        # docker's run(detach=True) does not wait for readiness, and the
        # first operation must not race etcd's startup.
        for _ in range(100):
            if healthy():
                return
            await asyncio.sleep(0.3)
        pytest.fail("etcd did not become healthy")

    async def scenario() -> None:
        client = await AsyncClient.connect([url])
        try:
            key = f"errors/restart/{uuid4().hex}".encode()
            await wait_healthy()
            await client.kv.put(key, b"before")

            etcd.stop(timeout=5)
            with pytest.raises(EtcdUnavailable):
                await asyncio.wait_for(client.kv.get(key), 15)

            etcd.start()
            await wait_healthy()

            # The same client, the same endpoint: etcd came back.
            await client.kv.put(key, b"after")
            pair = await client.kv.get(key)
            assert pair is not None
            assert pair.value == b"after"
        finally:
            with contextlib.suppress(Exception):
                etcd.remove(force=True)

    asyncio.run(asyncio.wait_for(scenario(), 120))
