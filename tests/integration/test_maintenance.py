"""Maintenance operations against a single etcd: the status fields,
defragmentation, the hash of keys up to a revision, and the snapshot —
its checksum, its size, the etcd tools accepting the file, the stream
ending, and the synchronous iterator behaving the same."""

import asyncio
import hashlib
import shutil
import subprocess
from pathlib import Path
from uuid import uuid4

import pytest

from etcd3_rpy import (
    AsyncClient,
    Client,
    EtcdInvalidArgument,
    EtcdRequestError,
    Status,
)

pytestmark = pytest.mark.integration

CHUNK_PAYLOAD = 256 * 1024


def a_key() -> bytes:
    return f"maint/{uuid4().hex}".encode()


async def write_payloads(client: AsyncClient, count: int, prefix: bytes) -> list[bytes]:
    """Write `count` large values under `prefix`; the keys come back for
    deletion."""
    keys = []
    for index in range(count):
        key = prefix + str(index).encode()
        await client.kv.put(key, bytes([index % 251]) * CHUNK_PAYLOAD)
        keys.append(key)
    return keys


def test_status_fields(etcd_url: str) -> None:
    async def scenario() -> None:
        async with await AsyncClient.connect([etcd_url]) as client:
            await client.kv.put(a_key(), b"v")
            status = await client.maintenance.status()
            assert isinstance(status, Status)
            assert status.version.startswith("3.")
            assert status.header.member_id > 0
            assert status.leader == status.header.member_id
            assert status.is_learner is False
            assert status.errors == []
            assert status.db_size > 0
            assert 0 < status.db_size_in_use <= status.db_size
            assert status.raft_index >= status.raft_applied_index > 0
            assert status.raft_term >= 1

    asyncio.run(asyncio.wait_for(scenario(), 30))


def test_status_fields_sync(etcd_url: str) -> None:
    with Client.connect([etcd_url]) as client:
        client.kv.put(a_key(), b"v")
        status = client.maintenance.status()
        assert status.leader == status.header.member_id
        assert status.is_learner is False
        assert status.errors == []


def test_defragment_returns_space(etcd_url: str) -> None:
    prefix = f"maint/defrag/{uuid4().hex}/".encode()

    async def scenario() -> None:
        async with await AsyncClient.connect([etcd_url]) as client:
            keys = await write_payloads(client, 24, prefix)
            for key in keys[::2]:
                await client.kv.delete(key)
            marker = await client.kv.put(a_key(), b"compact here")
            await client.kv.compact(marker.header.revision)
            before = (await client.maintenance.status()).db_size
            assert await client.maintenance.defragment() is None
            after = (await client.maintenance.status()).db_size
            assert after < before, (before, after)
            # The member serves requests during and after the rebuild.
            await client.kv.put(a_key(), b"still serving")

    asyncio.run(asyncio.wait_for(scenario(), 180))


def test_hash_kv_rules(etcd_url: str) -> None:
    async def scenario() -> None:
        async with await AsyncClient.connect([etcd_url]) as client:
            key = a_key()
            marker = await client.kv.put(key, b"v1")
            revision = marker.header.revision
            answer = await client.maintenance.hash_kv(revision)
            assert answer.hash > 0
            # On this session's etcd earlier tests may have compacted; the
            # boundary sits below the hashed revision.
            assert answer.compact_revision <= revision
            assert answer.header.revision >= revision
            # New writes do not change the hash of an old revision.
            await client.kv.put(a_key(), b"v2")
            again = await client.maintenance.hash_kv(revision)
            assert (again.hash, again.compact_revision) == (
                answer.hash,
                answer.compact_revision,
            )

    asyncio.run(asyncio.wait_for(scenario(), 60))


def test_hash_kv_changes_after_compaction(etcd_url: str) -> None:
    async def scenario() -> None:
        async with await AsyncClient.connect([etcd_url]) as client:
            prefix = f"maint/hash/{uuid4().hex}/".encode()
            keys = await write_payloads(client, 6, prefix)
            marker = await client.kv.put(keys[-1], b"once more")
            revision = marker.header.revision
            before = await client.maintenance.hash_kv(revision)
            # Compacting the history below the hashed revision changes the
            # hash of that revision; compacting at the revision itself
            # would remove nothing it covers.
            early = await client.kv.put(a_key(), b"boundary")
            await client.kv.compact(min(early.header.revision, revision - 1))
            after = await client.maintenance.hash_kv(revision)
            assert after.compact_revision != -1
            assert after.hash != before.hash
            # Later writes leave it stable.
            await client.kv.put(a_key(), b"v")
            assert await client.maintenance.hash_kv(revision) == after

    asyncio.run(asyncio.wait_for(scenario(), 120))


def test_hash_kv_refuses_compacted_future_and_small_revisions(etcd_url: str) -> None:
    async def scenario() -> None:
        async with await AsyncClient.connect([etcd_url]) as client:
            prefix = f"maint/hash2/{uuid4().hex}/".encode()
            keys = await write_payloads(client, 4, prefix)
            marker = await client.kv.put(keys[-1], b"once more")
            revision = marker.header.revision
            await client.kv.compact(revision)
            with pytest.raises(EtcdRequestError) as compacted:
                await client.maintenance.hash_kv(revision - 1)
            assert compacted.value.code == "OUT_OF_RANGE"
            with pytest.raises(EtcdRequestError) as future:
                await client.maintenance.hash_kv(revision + 1000)
            assert future.value.code == "OUT_OF_RANGE"
            for small in (0, -1):
                with pytest.raises(EtcdInvalidArgument):
                    await client.maintenance.hash_kv(small)

    asyncio.run(asyncio.wait_for(scenario(), 120))


def test_snapshot_checksum_size_and_restore(etcd_url: str) -> None:
    """The chunks form a database file: the last 32 bytes are the SHA-256
    of the rest, the size is the member's database file plus the
    checksum, and `etcdutl snapshot restore` accepts the file."""
    import docker

    from conftest import workspace_host_target

    work = Path("/workspaces/target/snapshot-test")
    host_work = workspace_host_target() / "snapshot-test"
    work.mkdir(parents=True, exist_ok=True)
    snapshot = work / "snap.db"
    try:

        async def scenario() -> tuple[int, bytes]:
            async with await AsyncClient.connect([etcd_url]) as client:
                await write_payloads(client, 4, f"maint/snap/{uuid4().hex}/".encode())
                status = await client.maintenance.status()
                stream = await client.maintenance.snapshot()
                total = 0
                digest = hashlib.sha256()
                tail = b""
                with snapshot.open("wb") as file:
                    async for chunk in stream:
                        file.write(chunk)
                        digest.update(tail)
                        tail = chunk
                        total += len(chunk)
                # The last chunk carries the checksum of everything before.
                digest.update(tail[:-32])
                assert tail[-32:] == digest.digest()
                assert total >= status.db_size + 32
                return total, tail

        total, _tail = asyncio.run(asyncio.wait_for(scenario(), 120))
        assert snapshot.stat().st_size == total

        engine = docker.from_env()
        container = engine.containers.create(
            "gcr.io/etcd-development/etcd:v3.5.36",
            ["etcdutl", "snapshot", "restore", "/snap/snap.db", "--data-dir", "/restore"],
            volumes={str(host_work): {"bind": "/snap", "mode": "ro"}},
        )
        try:
            container.start()
            outcome = container.wait(timeout=60)
            logs = container.logs().decode(errors="replace")
            assert outcome["StatusCode"] == 0, logs
        finally:
            container.remove(force=True)
    finally:
        shutil.rmtree(work, ignore_errors=True)


def test_snapshot_ends_cleanly(etcd_url: str) -> None:
    async def scenario() -> None:
        async with await AsyncClient.connect([etcd_url]) as client:
            stream = await client.maintenance.snapshot()
            chunks = 0
            async for chunk in stream:
                assert isinstance(chunk, bytes)
                chunks += 1
            assert chunks >= 1
            # The exhausted stream ends again without error, on every
            # further call.
            with pytest.raises(StopAsyncIteration):
                await stream.__anext__()
            with pytest.raises(StopAsyncIteration):
                await stream.__anext__()

    asyncio.run(asyncio.wait_for(scenario(), 60))


def test_snapshot_sync_iterator(etcd_url: str) -> None:
    with Client.connect([etcd_url]) as client:
        stream = client.maintenance.snapshot()
        chunks = list(stream)
        assert len(chunks) >= 1
        assert all(isinstance(chunk, bytes) for chunk in chunks)
        digest = hashlib.sha256()
        for chunk in chunks[:-1]:
            digest.update(chunk)
        assert chunks[-1][-32:] == digest.digest()
        # The exhausted iterator keeps ending.
        assert list(stream) == []
        assert list(stream) == []
