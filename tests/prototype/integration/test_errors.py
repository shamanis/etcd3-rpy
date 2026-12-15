"""Gate L10: error classes on the async, watch and sync paths.

The three classes are catchable separately: a gRPC handler must not
swallow a transport error and vice versa.
"""

import asyncio
import contextlib
from uuid import uuid4

import pytest

from etcd3_rpy import _native as n
from tests.conftest import start_etcd

pytestmark = pytest.mark.integration

DEAD_ENDPOINT = "http://127.0.0.1:1"


async def run_scenario(scenario, *args) -> object:
    return await asyncio.wait_for(scenario(*args), 60)


def test_transport_error_is_unavailable() -> None:
    async def scenario() -> None:
        dead = await n.par_connect([DEAD_ENDPOINT])
        try:
            await asyncio.wait_for(n.par_range(dead, b"k"), 15)
        except n.ProtoUnavailable:
            pass
        else:
            raise AssertionError("expected ProtoUnavailable for a dead endpoint")

    asyncio.run(run_scenario(scenario))


def test_grpc_error_is_grpc(client) -> None:
    async def scenario() -> None:
        try:
            await n.par_put(client, b"", b"x")  # empty key: etcd rejects it
        except n.ProtoGrpc:
            pass
        else:
            raise AssertionError("expected ProtoGrpc for an empty key")

    asyncio.run(run_scenario(scenario))


def test_categories_are_caught_separately() -> None:
    async def scenario() -> None:
        dead = await n.par_connect([DEAD_ENDPOINT])
        caught: set[str] = set()
        try:
            await asyncio.wait_for(n.par_range(dead, b"k"), 15)
        except n.ProtoGrpc:
            caught.add("grpc")
        except n.ProtoUnavailable:
            caught.add("unavailable")
        assert caught == {"unavailable"}, caught

    asyncio.run(run_scenario(scenario))


def test_sync_path_error_classes() -> None:
    dead = n.sync_connect([DEAD_ENDPOINT])
    caught: set[str] = set()
    try:
        n.sync_range(dead, b"k")
    except n.ProtoGrpc:
        caught.add("grpc")
    except n.ProtoUnavailable:
        caught.add("unavailable")
    assert caught == {"unavailable"}, caught


@pytest.mark.parametrize("scheme", ["w1", "w2"])
def test_stream_error_surfaces_from_anext(scheme) -> None:
    """The reader stores the stream error; `__anext__` raises it after
    draining what was buffered before etcd went away."""

    async def scenario() -> None:
        container, url = start_etcd()
        try:
            client = await n.par_connect([url])
            key = f"proto/err/{uuid4().hex}".encode()
            stream = await n.par_watch(client, key, scheme)
            await n.par_put(client, key, b"1")
            first = await asyncio.wait_for(stream.__anext__(), 10)
            assert first.value == b"1"
            container.stop()  # the server disappears under the live stream
            drained = 0
            while True:
                try:
                    await asyncio.wait_for(stream.__anext__(), 30)
                except StopAsyncIteration:
                    raise AssertionError("expected an error, not a clean end")
                except n.ProtoError as exc:
                    print(
                        f"[record] stream error class "
                        f"{type(exc).__name__} after {drained} drained events"
                    )
                    return
                else:
                    drained += 1
        finally:
            # the first stop may have already removed the container; the
            # second one is only for the failure paths
            with contextlib.suppress(Exception):
                container.stop(force=True)

    asyncio.run(run_scenario(scenario))
