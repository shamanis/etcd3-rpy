"""Cuts and learners: the status of a stopped member, the leadership
hand-over with a member down, the snapshot interrupted mid-stream, and
the two operations a learner refuses — with the snapshot as the
exception that still works."""

import asyncio
import contextlib
from uuid import uuid4

import pytest

from etcd3_rpy import AsyncClient, Client, EtcdRequestError, EtcdUnavailable
from conftest import retry_unhealthy

pytestmark = pytest.mark.integration

CHUNK_PAYLOAD = 256 * 1024


def test_a_stopped_member_answers_unavailable(own_cluster) -> None:  # type: ignore[no-untyped-def]
    async def scenario() -> None:
        urls = own_cluster.urls
        async with await AsyncClient.connect(urls) as client:
            own_cluster.stop("o1")
            with pytest.raises(EtcdUnavailable):
                await asyncio.wait_for(
                    client.maintenance.status(endpoint=urls[1]), 15
                )
            # The other members answer as usual.
            status = await client.maintenance.status(endpoint=urls[0])
            assert status.header.member_id > 0

    asyncio.run(asyncio.wait_for(scenario(), 90))


def test_move_leader_works_with_one_member_down(own_cluster) -> None:  # type: ignore[no-untyped-def]
    async def scenario() -> None:
        urls = own_cluster.urls
        async with await AsyncClient.connect(urls) as client:
            members = await client.cluster.member_list()
            own_cluster.stop("o1")
            stopped_id = next(m.id for m in members if m.name == "o1")
            target = next(m.id for m in members if m.name == "o0")
            # The stopped member must not be the target: it cannot lead.
            assert target != stopped_id
            await asyncio.wait_for(client.maintenance.move_leader(target), 20)
            status = await client.maintenance.status(endpoint=urls[0])
            assert status.leader == target

    asyncio.run(asyncio.wait_for(scenario(), 90))


def test_a_cut_ends_the_snapshot_stream(own_etcd_url) -> None:  # type: ignore[no-untyped-def]
    """etcd stops mid-stream: the next chunk raises, and the stream is
    over — every further iteration ends."""
    container, url = own_etcd_url

    async def scenario() -> None:
        client = await AsyncClient.connect([url])
        try:
            key = f"maint/cut/{uuid4().hex}/".encode()
            for index in range(120):
                await client.kv.put(key + str(index).encode(), b"x" * CHUNK_PAYLOAD)
            stream = await client.maintenance.snapshot()
            first = await asyncio.wait_for(stream.__anext__(), 15)
            assert isinstance(first, bytes)
            container.stop()
            started = 0.0
            with pytest.raises(EtcdUnavailable):
                while True:
                    chunk = await asyncio.wait_for(stream.__anext__(), 15)
                    started += len(chunk)
            # The stream is exhausted; the next iteration only ends.
            with pytest.raises(StopAsyncIteration):
                await stream.__anext__()
            with pytest.raises(StopAsyncIteration):
                await stream.__anext__()
        finally:
            with contextlib.suppress(Exception):
                await client.close()

    asyncio.run(asyncio.wait_for(scenario(), 180))


def test_a_learner_refuses_defragmentation_but_serves_snapshots(
    own_cluster,
) -> None:  # type: ignore[no-untyped-def]
    async def scenario() -> None:
        urls = own_cluster.urls
        async with await AsyncClient.connect(urls) as client:
            from conftest import CLUSTER_HOST, free_port

            peer_port = free_port()
            peer_url = f"http://{CLUSTER_HOST}:{peer_port}"
            learner = await retry_unhealthy(
                lambda: client.cluster.member_add([peer_url], learner=True)
            )
            assert learner.is_learner
            node = own_cluster.add("learner", peer_url)
            await asyncio.sleep(2)  # the learner catches up with the leader
            # The learner is addressed through a client that knows its
            # address: `endpoint` must be one of the connect addresses.
            async with await AsyncClient.connect([node.url]) as to_learner:
                # UNAVAILABLE on 3.5, FAILED_PRECONDITION on 3.6+; the
                # message is the same on every supported line.
                with pytest.raises((EtcdUnavailable, EtcdRequestError)) as refused:
                    await asyncio.wait_for(to_learner.maintenance.defragment(), 20)
                assert "rpc not supported for learner" in str(refused.value)
                # The snapshot works on a learner.
                stream = await asyncio.wait_for(to_learner.maintenance.snapshot(), 20)
                chunks = 0
                async for _chunk in stream:
                    chunks += 1
                assert chunks >= 1
            await retry_unhealthy(lambda: client.cluster.member_remove(learner.id))

    asyncio.run(asyncio.wait_for(scenario(), 180))


def test_a_learner_refuses_defragmentation_sync(own_cluster) -> None:  # type: ignore[no-untyped-def]
    from conftest import CLUSTER_HOST, free_port

    urls = own_cluster.urls
    with Client.connect(urls) as client:
        peer_url = f"http://{CLUSTER_HOST}:{free_port()}"
        learner = asyncio.run(
            retry_unhealthy(lambda: client.cluster.member_add([peer_url], learner=True))
        )
        node = own_cluster.add("learner2", peer_url)
        with Client.connect([node.url]) as to_learner:
            with pytest.raises((EtcdUnavailable, EtcdRequestError)) as refused:
                to_learner.maintenance.defragment()
            assert "rpc not supported for learner" in str(refused.value)
        asyncio.run(retry_unhealthy(lambda: client.cluster.member_remove(learner.id)))


def test_one_member_down_keeps_the_cluster_serving(
    own_cluster,
) -> None:  # type: ignore[no-untyped-def]
    """One stopped member does not make the cluster sick: the list is
    still served by the healthy majority, and no alarm is raised."""
    async def scenario() -> None:
        urls = own_cluster.urls
        own_cluster.stop("o2")
        # The list goes through the live members only: the balanced
        # channel of a three-address client may land on the dead one.
        live = [url for name, url in zip(("o0", "o1", "o2"), urls) if name != "o2"]
        async with await AsyncClient.connect(live) as client:
            members = await client.cluster.member_list()
            assert len(members) == 3
            alarms = await client.maintenance.alarms()
            assert alarms == []

    asyncio.run(asyncio.wait_for(scenario(), 90))
