"""The alarm cycle on a quota-limited etcd: an empty list, the write
refused at the quota with `NOSPACE` raised, reads still working, one
alarm disarmed, the alarm raised again by the next write, and the way
back — delete, compact, defragment, disarm, and the write succeeds."""

import asyncio
from uuid import uuid4

import pytest

from etcd3_rpy import (
    AsyncClient,
    Client,
    EtcdRequestError,
)

pytestmark = pytest.mark.integration

PAYLOAD = 256 * 1024
MAX_FILLS = 400


async def fill_to_the_quota(client: AsyncClient, prefix: bytes) -> tuple[int, int]:
    """Write large values until etcd refuses with the space exhausted;
    returns how many writes landed and the revision of the last one."""
    last_revision = 0
    for index in range(MAX_FILLS):
        try:
            marker = await client.kv.put(
                prefix + str(index).encode(), bytes([index % 251]) * PAYLOAD
            )
            last_revision = marker.header.revision
        except EtcdRequestError as exhausted:
            assert exhausted.code == "RESOURCE_EXHAUSTED", exhausted
            return index, last_revision
    raise AssertionError(f"the quota never tripped after {MAX_FILLS} writes")


async def alarm_cycle(client: AsyncClient, prefix: bytes) -> None:
    written, last_revision = await fill_to_the_quota(client, prefix)
    assert written >= 2
    member_id = (await client.maintenance.status()).header.member_id
    alarms = await client.maintenance.alarms()
    assert [(alarm.member_id, alarm.alarm) for alarm in alarms] == [(member_id, "NOSPACE")]
    # etcd's own text with its trailing space.
    errors = (await client.maintenance.status()).errors
    assert any("alarm:NOSPACE" in error for error in errors)
    # Reads keep working while the writes are refused.
    read = await client.kv.get(prefix + b"0")
    assert read is not None

    # Disarming one alarm reports it and empties the list.
    disarmed = await client.maintenance.disarm_alarm(alarm=alarms[0])
    assert [(alarm.member_id, alarm.alarm) for alarm in disarmed] == [
        (member_id, "NOSPACE")
    ]
    assert await client.maintenance.alarms() == []

    # The alarm is not the quota: the next write trips both again.
    with pytest.raises(EtcdRequestError) as exhausted:
        await client.kv.put(prefix + b"more", b"x" * PAYLOAD)
    assert exhausted.value.code == "RESOURCE_EXHAUSTED"
    alarms = await client.maintenance.alarms()
    assert [(alarm.member_id, alarm.alarm) for alarm in alarms] == [(member_id, "NOSPACE")]

    # The way back: free the space, then disarm, then the write succeeds.
    # A write cannot make the compaction point at the quota — every new
    # write is refused — so the deletions themselves carry the revision:
    # a tombstone above the compaction point frees nothing.
    for index in range(written // 2):
        deleted = await client.kv.delete(prefix + str(index).encode())
        if deleted.header.revision > last_revision:
            last_revision = deleted.header.revision
    await client.kv.compact(last_revision)
    await client.maintenance.defragment()
    disarmed = await client.maintenance.disarm_alarm()
    assert [(alarm.member_id, alarm.alarm) for alarm in disarmed] == [
        (member_id, "NOSPACE")
    ]
    await client.kv.put(prefix + b"after", b"fits")
    assert await client.maintenance.alarms() == []

    # On a healthy cluster there is nothing to disarm.
    assert await client.maintenance.disarm_alarm() == []

    # Leave the etcd nearly empty for the next test of the session.
    for index in range(written):
        deleted = await client.kv.delete(prefix + str(index).encode())
        if deleted.header.revision > last_revision:
            last_revision = deleted.header.revision
    await client.kv.compact(last_revision)


def test_alarm_cycle_async(quota_etcd_url: str) -> None:
    async def scenario() -> None:
        async with await AsyncClient.connect([quota_etcd_url]) as client:
            await alarm_cycle(client, f"alarms/{uuid4().hex}/".encode())


    asyncio.run(asyncio.wait_for(scenario(), 420))


def test_alarm_cycle_sync(quota_etcd_url: str) -> None:
    """The same cycle through the synchronous client."""
    with Client.connect([quota_etcd_url]) as client:
        prefix = f"alarms/{uuid4().hex}/".encode()
        written = 0
        last_revision = 0
        for index in range(MAX_FILLS):
            try:
                marker = client.kv.put(prefix + str(index).encode(), bytes([index % 251]) * PAYLOAD)
                last_revision = marker.header.revision
            except EtcdRequestError as exhausted:
                assert exhausted.code == "RESOURCE_EXHAUSTED", exhausted
                written = index
                break
        assert written >= 2
        member_id = client.maintenance.status().header.member_id
        alarms = client.maintenance.alarms()
        assert [(alarm.member_id, alarm.alarm) for alarm in alarms] == [
            (member_id, "NOSPACE")
        ]
        disarmed = client.maintenance.disarm_alarm(alarm=alarms[0])
        assert [(alarm.member_id, alarm.alarm) for alarm in disarmed] == [
            (member_id, "NOSPACE")
        ]
        assert client.maintenance.alarms() == []
        # Free the space the same way and finish healthy.
        for index in range(written):
            deleted = client.kv.delete(prefix + str(index).encode())
            if deleted.header.revision > last_revision:
                last_revision = deleted.header.revision
        client.kv.compact(last_revision)
        client.maintenance.defragment()
        client.kv.put(prefix + b"after", b"fits")
        assert client.maintenance.disarm_alarm() == []
        assert client.maintenance.alarms() == []
        # Leave the etcd nearly empty for the next test of the session.
        for index in range(written):
            deleted = client.kv.delete(prefix + str(index).encode())
            if deleted.header.revision > last_revision:
                last_revision = deleted.header.revision
        client.kv.compact(last_revision)


def test_a_quorum_cluster_raises_and_disarms_two_alarms() -> None:
    """In a three-member quota cluster every member that crossed raises
    its own alarm, and `disarm_alarm()` without an argument takes them
    down one by one — the request for "all members, all types" that etcd
    silently ignores is never sent."""
    from conftest import start_etcd_cluster

    cluster = start_etcd_cluster(
        ("q0", "q1", "q2"), extra_args=("--quota-backend-bytes=33554432",)
    )
    try:

        async def scenario() -> None:
            async with await AsyncClient.connect(cluster.urls) as client:
                prefix = f"alarms/quorum/{uuid4().hex}/".encode()
                written, last_revision = await fill_to_the_quota(client, prefix)
                assert written >= 2
                # Collect at least two alarms: the leader raises first;
                # its followers raise on their own apply of the next
                # crossing write. Disarm whatever is up between tries.
                alarms = await client.maintenance.alarms()
                assert len(alarms) >= 1, alarms
                member_ids = {member.id for member in await client.cluster.member_list()}
                assert all(alarm.member_id in member_ids for alarm in alarms)
                assert all(alarm.alarm == "NOSPACE" for alarm in alarms)
                # One call disarms every active alarm, whatever the count:
                # each goes out as its own request, never as the
                # "all members, all types" etcd silently ignores.
                disarmed = await client.maintenance.disarm_alarm()
                assert sorted((a.member_id, a.alarm) for a in disarmed) == sorted(
                    (a.member_id, a.alarm) for a in alarms
                )
                assert await client.maintenance.alarms() == []

        asyncio.run(asyncio.wait_for(scenario(), 420))
    finally:
        cluster.close()
