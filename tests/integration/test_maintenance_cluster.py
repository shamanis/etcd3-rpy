"""Addressing one member of a three-member cluster: `status` per
endpoint, the balanced default, the foreign-address refusal, equal hashes
through every member, the leadership hand-over from any address, and the
refusals around it. The identifier range checks close the group."""

import asyncio
from uuid import uuid4

import pytest

from etcd3_rpy import (
    AsyncClient,
    Client,
    EtcdInvalidArgument,
    EtcdRequestError,
    EtcdRuntimeError,
    HashKVResponse,
)

pytestmark = pytest.mark.integration


def test_status_addresses_a_member_per_endpoint(cluster_urls: list[str]) -> None:
    async def scenario() -> None:
        async with await AsyncClient.connect(cluster_urls) as client:
            members = await client.cluster.member_list()
            ids = {member.id for member in members}
            assert len(ids) == 3
            answered = set()
            for url in cluster_urls:
                status = await client.maintenance.status(endpoint=url)
                assert status.header.member_id in ids
                answered.add(status.header.member_id)
            # Each endpoint answered by itself: three different members.
            assert len(answered) == 3

    asyncio.run(asyncio.wait_for(scenario(), 60))


def test_status_without_endpoint_reaches_different_members(cluster_urls: list[str]) -> None:
    async def scenario() -> None:
        async with await AsyncClient.connect(cluster_urls) as client:
            answered = set()
            for _ in range(30):
                status = await client.maintenance.status()
                answered.add(status.header.member_id)
                if len(answered) >= 2:
                    break
            assert len(answered) >= 2, "the balanced channel never left the first member"

    asyncio.run(asyncio.wait_for(scenario(), 60))


def test_a_single_address_client_takes_its_own_endpoint(cluster_urls: list[str]) -> None:
    async def scenario() -> None:
        # One address in `connect`, the same one spelled in `endpoint`.
        async with await AsyncClient.connect([cluster_urls[0]]) as client:
            status = await client.maintenance.status(endpoint=cluster_urls[0])
            assert status.header.member_id > 0

    asyncio.run(asyncio.wait_for(scenario(), 60))


def test_a_foreign_endpoint_is_refused_before_the_wire() -> None:
    async def scenario() -> None:
        # Nothing listens at :1; a refusal must come from the argument
        # check, not the network.
        async with await AsyncClient.connect(["http://127.0.0.1:1"]) as client:
            with pytest.raises(EtcdInvalidArgument):
                await client.maintenance.status(endpoint="http://127.0.0.1:2")

    asyncio.run(asyncio.wait_for(scenario(), 30))


def test_a_foreign_endpoint_is_refused_before_the_wire_sync() -> None:
    with Client.connect(["http://127.0.0.1:1"]) as client:
        with pytest.raises(EtcdInvalidArgument):
            client.maintenance.status(endpoint="http://127.0.0.1:2")


def test_hashes_agree_through_every_member(cluster_urls: list[str]) -> None:
    async def scenario() -> None:
        async with await AsyncClient.connect(cluster_urls) as client:
            key = f"maint/hash/{uuid4().hex}".encode()
            marker = await client.kv.put(key, b"same")
            revision = marker.header.revision

            # A follower answers OUT_OF_RANGE "future revision" until it
            # applies the leader's revision; a loaded runner can lose that
            # race, so wait for every member to catch up.
            async def applied_hash(url: str) -> HashKVResponse:
                for _ in range(40):
                    try:
                        return await client.maintenance.hash_kv(revision, endpoint=url)
                    except EtcdRequestError as refused:
                        if refused.code != "OUT_OF_RANGE":
                            raise
                        await asyncio.sleep(0.25)
                raise AssertionError(f"{url} never applied revision {revision}")

            answers = [await applied_hash(url) for url in cluster_urls]
            assert answers[0] == answers[1] == answers[2]

    asyncio.run(asyncio.wait_for(scenario(), 60))


def test_move_leader_rotates_through_any_address(cluster_urls: list[str]) -> None:
    async def scenario() -> None:
        async with await AsyncClient.connect(cluster_urls) as client:
            members = sorted(await client.cluster.member_list(), key=lambda m: m.id)
            for member in members:
                await client.maintenance.move_leader(member.id)
                status = await client.maintenance.status()
                assert status.leader == member.id, member

    asyncio.run(asyncio.wait_for(scenario(), 120))


def test_move_leader_refuses_an_unknown_member(cluster_urls: list[str]) -> None:
    async def scenario() -> None:
        async with await AsyncClient.connect(cluster_urls) as client:
            with pytest.raises(EtcdRequestError) as refused:
                await client.maintenance.move_leader(12345)
            assert refused.value.code == "FAILED_PRECONDITION"

    asyncio.run(asyncio.wait_for(scenario(), 60))


def test_move_leader_without_the_leader_among_the_addresses(cluster_urls: list[str]) -> None:
    """A client on one follower only: the leader is never among its
    addresses, which is a configuration mistake named by the error."""
    async def scenario() -> None:
        async with await AsyncClient.connect(cluster_urls) as client:
            members = await client.cluster.member_list()
            leader_id = (await client.maintenance.status()).leader
            follower_url = next(m.client_urls[0] for m in members if m.id != leader_id)
        # A fresh client bound to the follower alone.
        async with await AsyncClient.connect([follower_url]) as client:
            with pytest.raises(EtcdInvalidArgument) as wrong:
                await client.maintenance.move_leader(leader_id)
            assert "not among" in str(wrong.value)

    asyncio.run(asyncio.wait_for(scenario(), 60))


def test_operations_after_close_are_runtime_errors(cluster_urls: list[str]) -> None:
    async def scenario() -> None:
        client = await AsyncClient.connect(cluster_urls)
        await client.close()
        with pytest.raises(EtcdRuntimeError):
            await client.maintenance.status(endpoint=cluster_urls[0])
        with pytest.raises(EtcdRuntimeError):
            await client.cluster.member_list()

    asyncio.run(asyncio.wait_for(scenario(), 60))


def test_identifiers_must_fit_the_unsigned_64_bit_range(cluster_urls: list[str]) -> None:
    async def scenario() -> None:
        async with await AsyncClient.connect(cluster_urls) as client:
            for bad in (-1, 2**64):
                with pytest.raises(EtcdInvalidArgument):
                    await client.cluster.member_remove(bad)
                with pytest.raises(EtcdInvalidArgument):
                    await client.cluster.member_promote(bad)
                with pytest.raises(EtcdInvalidArgument):
                    await client.cluster.member_update(bad, ["http://m:2380"])
                with pytest.raises(EtcdInvalidArgument):
                    await client.maintenance.move_leader(bad)

    asyncio.run(asyncio.wait_for(scenario(), 60))


def test_the_sync_client_addresses_members_too(cluster_urls: list[str]) -> None:
    with Client.connect(cluster_urls) as client:
        members = client.cluster.member_list()
        assert len(members) == 3
        status = client.maintenance.status(endpoint=cluster_urls[1])
        assert status.header.member_id > 0
        leader_id = client.maintenance.status().leader
        client.maintenance.move_leader(members[0].id)
        assert client.maintenance.status().leader == members[0].id
        # Leave the leadership where it was found, so the other tests
        # keep a predictable cluster.
        client.maintenance.move_leader(leader_id)
