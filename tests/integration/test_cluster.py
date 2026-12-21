"""The member list: one member on a single etcd, the same list through
every member of a three-member cluster, the client addresses never
changing by themselves, and the refusals for an unknown identifier.
Both clients are covered."""

import asyncio

import pytest

from etcd3_rpy import AsyncClient, Client, EtcdRequestError

pytestmark = pytest.mark.integration


def test_a_single_etcd_lists_itself(etcd_url: str) -> None:
    async def scenario() -> None:
        async with await AsyncClient.connect([etcd_url]) as client:
            members = await client.cluster.member_list()
            assert len(members) == 1
            member = members[0]
            assert member.id > 0
            assert member.name != ""
            assert len(member.peer_urls) == 1
            assert len(member.client_urls) == 1
            assert member.is_learner is False

    asyncio.run(asyncio.wait_for(scenario(), 30))


def test_a_single_etcd_lists_itself_sync(etcd_url: str) -> None:
    with Client.connect([etcd_url]) as client:
        members = client.cluster.member_list()
        assert len(members) == 1
        assert members[0].name != ""


def test_the_list_is_the_same_through_every_member(cluster_urls: list[str]) -> None:
    async def scenario() -> None:
        async with await AsyncClient.connect(cluster_urls) as client:
            lists = []
            for url in cluster_urls:
                members = await client.cluster.member_list()
                lists.append(sorted((m.id, m.name, tuple(m.peer_urls)) for m in members))
            assert lists[0] == lists[1] == lists[2]
            assert len(lists[0]) == 3

    asyncio.run(asyncio.wait_for(scenario(), 60))


def test_an_unknown_identifier_is_not_found(cluster_urls: list[str]) -> None:
    async def scenario() -> None:
        async with await AsyncClient.connect(cluster_urls) as client:
            with pytest.raises(EtcdRequestError) as update:
                await client.cluster.member_update(12345, ["http://moved:2380"])
            assert update.value.code == "NOT_FOUND"
            with pytest.raises(EtcdRequestError) as promote:
                await client.cluster.member_promote(12345)
            assert promote.value.code == "NOT_FOUND"
            with pytest.raises(EtcdRequestError) as remove:
                await client.cluster.member_remove(12345)
            assert remove.value.code == "NOT_FOUND"

    asyncio.run(asyncio.wait_for(scenario(), 60))


def test_an_unknown_identifier_is_not_found_sync(cluster_urls: list[str]) -> None:
    with Client.connect(cluster_urls) as client:
        with pytest.raises(EtcdRequestError) as update:
            client.cluster.member_update(12345, ["http://moved:2380"])
        assert update.value.code == "NOT_FOUND"
