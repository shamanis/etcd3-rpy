"""The rights of the maintenance operations: without the `root` role the
member reads succeed and the rebuilds are refused with `EtcdAuthFailed`
and the `UNKNOWN` code; the membership changes and the leadership are
refused with `PERMISSION_DENIED`; without an identity the refusal carries
the connect hint. A pinned connection authenticates itself and survives
the token TTL."""

import asyncio
import time

import pytest

from _etcd_auth import STALE_SIMPLE_TOKEN_WAIT

from etcd3_rpy import (
    AsyncClient,
    Client,
    EtcdAuthFailed,
    EtcdRequestError,
)

pytestmark = pytest.mark.integration

# The fixtures provision `alice` with a role on `w/`, `bob` with a role
# on `r/`, `carol` with none; `root` rules them all (see conftest).


def test_a_member_reader_may_read_but_not_rebuild(auth_urls: list[str]) -> None:
    async def scenario() -> None:
        async with await AsyncClient.connect(auth_urls, user="alice", password="alicepw") as client:
            status = await client.maintenance.status()
            assert status.header.member_id > 0
            assert await client.maintenance.alarms() == []
            members = await client.cluster.member_list()
            assert len(members) == 1
            # The rebuilds are identity failures — the snapshot is refused
            # at its creation, before any chunk. The server reports them
            # as UNKNOWN on 3.5 and as PERMISSION_DENIED on 3.6+; the
            # class is EtcdAuthFailed either way.
            with pytest.raises(EtcdAuthFailed) as snap:
                await client.maintenance.snapshot()
            assert snap.value.code in {"UNKNOWN", "PERMISSION_DENIED"}
            for refused in (
                client.maintenance.defragment(),
                client.maintenance.hash_kv(1),
            ):
                with pytest.raises(EtcdAuthFailed) as auth:
                    await asyncio.wait_for(refused, 20)
                assert auth.value.code in {"UNKNOWN", "PERMISSION_DENIED"}, auth.value
                assert "permission denied" in str(auth.value)
                assert not isinstance(auth.value, EtcdRequestError)
            # The membership and the leadership are PERMISSION_DENIED.
            with pytest.raises(EtcdAuthFailed) as member:
                await client.cluster.member_add(["http://new:2380"])
            assert member.value.code == "PERMISSION_DENIED"
            with pytest.raises(EtcdAuthFailed) as leader:
                await client.maintenance.move_leader(members[0].id)
            assert leader.value.code == "PERMISSION_DENIED"
            # Nothing changed: still one member, same leader.
            assert len(await client.cluster.member_list()) == 1
            assert (await client.maintenance.status()).leader == members[0].id

    asyncio.run(asyncio.wait_for(scenario(), 120))


def test_a_key_reader_reads_the_member_lists(auth_urls: list[str]) -> None:
    async def scenario() -> None:
        async with await AsyncClient.connect(auth_urls, user="bob", password="bobpw") as client:
            assert (await client.maintenance.status()).header.member_id > 0
            assert await client.maintenance.alarms() == []
            assert len(await client.cluster.member_list()) == 1

    asyncio.run(asyncio.wait_for(scenario(), 60))


def test_root_does_everything(auth_urls: list[str]) -> None:
    async def scenario() -> None:
        async with await AsyncClient.connect(auth_urls, user="root", password="rootpw") as client:
            assert await client.maintenance.defragment() is None
            assert (await client.maintenance.hash_kv(1)).hash > 0
            stream = await client.maintenance.snapshot()
            chunk = await asyncio.wait_for(anext(stream), 20)
            assert isinstance(chunk, bytes)
            member = await client.cluster.member_list()
            await client.maintenance.move_leader(member[0].id)

    asyncio.run(asyncio.wait_for(scenario(), 120))


def test_root_does_everything_sync(auth_urls: list[str]) -> None:
    with Client.connect(auth_urls, user="root", password="rootpw") as client:
        assert client.maintenance.defragment() is None
        assert (client.maintenance.hash_kv(1)).hash > 0
        chunks = list(client.maintenance.snapshot())
        assert len(chunks) >= 1
        member = client.cluster.member_list()
        client.maintenance.move_leader(member[0].id)


def test_without_an_identity_the_maintenance_refusal_carries_the_hint(
    auth_urls: list[str],
) -> None:
    async def scenario() -> None:
        client = await AsyncClient.connect(auth_urls)
        try:
            # UNKNOWN "auth: user name is empty" on 3.5, INVALID_ARGUMENT
            # "etcdserver: user name is empty" on 3.6+ — an identity
            # failure with the user/certificate hint either way.
            with pytest.raises(EtcdAuthFailed) as rebuild:
                await client.maintenance.defragment()
            assert rebuild.value.code in {"UNKNOWN", "INVALID_ARGUMENT"}
            assert "user name is empty" in str(rebuild.value)
            notes = "\n".join(getattr(rebuild.value, "__notes__", []))
            assert "user" in notes and "certificate" in notes
            # The data-style calls refuse with the INVALID_ARGUMENT code.
            with pytest.raises(EtcdAuthFailed) as listed:
                await client.cluster.member_list()
            assert listed.value.code == "INVALID_ARGUMENT"
        finally:
            await client.close()

    asyncio.run(asyncio.wait_for(scenario(), 60))


def test_a_pinned_connection_authenticates_itself(auth_urls: list[str]) -> None:
    """Each pinned connection carries the credentials: addressing the
    second endpoint works right away and after the token is long stale."""
    async def scenario() -> None:
        async with await AsyncClient.connect(auth_urls, user="alice", password="alicepw") as client:
            first = await client.maintenance.status(endpoint=auth_urls[0])
            second = await client.maintenance.status(endpoint=auth_urls[1])
            assert first.header.member_id == second.header.member_id
            time.sleep(STALE_SIMPLE_TOKEN_WAIT)
            # The shared token is stale by now; the pinned client renews
            # its own.
            again = await client.maintenance.status(endpoint=auth_urls[1])
            assert again.header.member_id == second.header.member_id

    asyncio.run(asyncio.wait_for(scenario(), 120))
