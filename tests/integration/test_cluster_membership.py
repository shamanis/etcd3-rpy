"""The full life of a cluster member, driven against a private
three-member cluster: registering a voting member and starting it,
the learner path with its refusals, the promotion, the address change
with a restart, the removal — and the refusals while one member is
down. The retry helper absorbs the five-second health window etcd
requires between membership changes."""

import asyncio
import socket
import time

import pytest

from etcd3_rpy import (
    AsyncClient,
    Client,
    EtcdInvalidArgument,
    EtcdRequestError,
    EtcdUnavailable,
)
from conftest import CLUSTER_HOST, retry_unhealthy

pytestmark = pytest.mark.integration


def free_port() -> int:
    with socket.socket() as sock:
        sock.bind(("0.0.0.0", 0))
        return sock.getsockname()[1]


def a_peer_url() -> str:
    return f"http://{CLUSTER_HOST}:{free_port()}"


def test_a_voting_member_is_registered_started_and_updated(own_cluster) -> None:  # type: ignore[no-untyped-def]
    async def scenario() -> None:
        urls = own_cluster.urls
        async with await AsyncClient.connect(urls) as client:
            peer = a_peer_url()
            added = await retry_unhealthy(lambda: client.cluster.member_add([peer]))
            assert added.id > 0
            assert added.name == ""
            assert added.client_urls == []
            assert added.is_learner is False
            # etcd derives the identity from the peer URLs: the cluster
            # knows the URL already.
            with pytest.raises(EtcdRequestError) as taken:
                await client.cluster.member_add([peer])
            assert taken.value.code == "FAILED_PRECONDITION"
            own_cluster.add("v1", peer)
            members = {m.name: m for m in await client.cluster.member_list()}
            assert members["v1"].id == added.id
            assert members["v1"].name == "v1"
            assert len(members["v1"].client_urls) == 1
            # The new member serves reads and writes right away.
            async with await AsyncClient.connect([members["v1"].client_urls[0]]) as fresh:
                await fresh.kv.put(b"membership/v1", b"serving")

            # The address change: update, restart on the new peer port,
            # and the member is back with its data.
            new_peer = a_peer_url()
            after_update = await client.cluster.member_update(added.id, [new_peer])
            assert next(m for m in after_update if m.id == added.id).peer_urls == [new_peer]
            own_cluster.restart("v1", peer_port=int(new_peer.rsplit(":", 1)[1]))
            members = {m.name: m for m in await client.cluster.member_list()}
            assert members["v1"].peer_urls == [new_peer]
            async with await AsyncClient.connect([members["v1"].client_urls[0]]) as fresh:
                await fresh.kv.put(b"membership/v1", b"back")
            client_urls = own_cluster.nodes["v1"].url

            # The client addresses never change by themselves: a client
            # on the old addresses keeps working.
            async with await AsyncClient.connect(urls) as old:
                await old.kv.put(b"membership/old", b"fine")

            # The removal: the list shrinks, and the removed process
            # exits on its own.
            remaining = await client.cluster.member_remove(added.id)
            assert all(m.id != added.id for m in remaining)
            # The removed member refuses while it shuts down, then the
            # address simply stops answering; the transport words vary
            # with the moment ("raft: stopped", a broken pipe, a refused
            # connection) — the class is the contract.
            probe = Client.connect([client_urls])
            try:
                with pytest.raises(EtcdUnavailable) as gone:
                    probe.maintenance.status()
            finally:
                probe.close()
            own_cluster.remove("v1")

    asyncio.run(asyncio.wait_for(scenario(), 300))


def test_a_learner_is_registered_promoted_and_refused_twice(own_cluster) -> None:  # type: ignore[no-untyped-def]
    async def scenario() -> None:
        urls = own_cluster.urls
        async with await AsyncClient.connect(urls) as client:
            peer = a_peer_url()
            learner = await retry_unhealthy(
                lambda: client.cluster.member_add([peer], learner=True)
            )
            assert learner.is_learner
            members = {m.name: m for m in await client.cluster.member_list()}
            listed = next(m for m in members.values() if m.id == learner.id)
            assert listed.is_learner and listed.name == ""
            # A second learner is refused while one is in the cluster.
            with pytest.raises(EtcdRequestError) as second:
                await client.cluster.member_add([a_peer_url()], learner=True)
            assert second.value.code == "FAILED_PRECONDITION"
            members = {m.name: m for m in await client.cluster.member_list()}
            assert next(m for m in members.values() if m.id == learner.id).is_learner
            # Promoting before the process has even started is refused.
            with pytest.raises(EtcdRequestError) as early:
                await client.cluster.member_promote(learner.id)
            assert early.value.code == "FAILED_PRECONDITION"
            assert "in sync with leader" in str(early.value)
            own_cluster.add("l1", peer)
            # Promoting is retried until the learner has caught up.
            deadline = time.monotonic() + 30
            while True:
                try:
                    await client.cluster.member_promote(learner.id)
                    break
                except EtcdRequestError as not_yet:
                    if not_yet.code != "FAILED_PRECONDITION" or time.monotonic() > deadline:
                        raise
                    await asyncio.sleep(0.5)
            # The promotion lands in member_list not instantly: the
            # apply spreads over raft logs, so the first read can still
            # report the learner. Poll until it flips.
            deadline = time.monotonic() + 30
            listed = None
            while time.monotonic() < deadline:
                members = {
                    m.id: m for m in await client.cluster.member_list()
                }
                listed = members.get(learner.id)
                if listed is not None and listed.is_learner is False:
                    break
                await asyncio.sleep(0.5)
            assert listed is not None and listed.is_learner is False, (
                f"the learner was never seen promoted: {listed!r}"
            )
            # A voting member cannot be promoted, and the learner spot is
            # free again.
            with pytest.raises(EtcdRequestError) as voting:
                await client.cluster.member_promote(learner.id)
            assert voting.value.code == "FAILED_PRECONDITION"
            extra = await client.cluster.member_add([a_peer_url()], learner=True)
            assert extra.is_learner
            await client.cluster.member_remove(extra.id)
            await client.cluster.member_remove(learner.id)

    asyncio.run(asyncio.wait_for(scenario(), 300))


def test_malformed_peer_urls_are_invalid_arguments(own_cluster) -> None:  # type: ignore[no-untyped-def]
    async def scenario() -> None:
        urls = own_cluster.urls
        async with await AsyncClient.connect(urls) as client:
            # The empty list never leaves the library.
            with pytest.raises(EtcdInvalidArgument):
                await client.cluster.member_add([])
            # The URL grammar is etcd's: a refused scheme comes back as
            # INVALID_ARGUMENT.
            for bad in (["ftp://nowhere:2380"], ["not a url"]):
                with pytest.raises(EtcdRequestError) as refused:
                    await client.cluster.member_add(bad)
                assert refused.value.code == "INVALID_ARGUMENT", (bad, refused.value)

    asyncio.run(asyncio.wait_for(scenario(), 120))


def test_a_member_down_refuses_the_membership_changes(own_cluster) -> None:  # type: ignore[no-untyped-def]
    async def scenario() -> None:
        urls = own_cluster.urls
        async with await AsyncClient.connect(urls) as client:
            own_cluster.stop("o1")
            # The removal mirrors the probe: the stopped member leaves,
            # and the two live members keep the quorum.
            live = [url for name, url in zip(("o0", "o1", "o2"), urls) if name != "o1"]
            # The change calls go to the live members only: the balanced
            # channel of a three-address client may land on the dead one
            # and answer a plain connection refusal instead.
            async with await AsyncClient.connect(live) as survivor:
                # Adding is refused: the change would risk the quorum.
                with pytest.raises(EtcdUnavailable) as added:
                    await survivor.cluster.member_add([a_peer_url()])
                assert "unhealthy cluster" in str(added.value)
                members = await survivor.cluster.member_list()
                started_id = next(m.id for m in members if m.name == "o0")
                stopped_id = next(m.id for m in members if m.name == "o1")
                # Removing a started member is refused for the same reason.
                with pytest.raises(EtcdUnavailable) as removed:
                    await survivor.cluster.member_remove(started_id)
                assert "unhealthy cluster" in str(removed.value)
                # The stopped member itself is not part of the active
                # quorum: removing it passes - but only after etcd has
                # stepped the down member out; until then the change is
                # refused with "unhealthy cluster". The step-down takes
                # about an election timeout: poll with a deadline instead
                # of racing it (the 0.2.0 CI flaked exactly here).
                deadline = time.monotonic() + 30
                remaining = None
                remove_error: EtcdUnavailable | None = None
                while time.monotonic() < deadline:
                    try:
                        remaining = await survivor.cluster.member_remove(stopped_id)
                        remove_error = None
                        break
                    except EtcdUnavailable as unhealthy:
                        if "unhealthy cluster" not in str(unhealthy):
                            raise
                        remove_error = unhealthy
                        await asyncio.sleep(0.5)
                assert remaining is not None, (
                    f"the down member was never removed: {remove_error!r}"
                )
            assert all(m.id != stopped_id for m in remaining)
            own_cluster.remove("o1")

    asyncio.run(asyncio.wait_for(scenario(), 300))
