"""How a user writes etcd3-rpy: fully annotated, mypy-strict clean.

This file is part of the mypy run in `make ci`; a stub that loses a type
("Returning Any") fails the pipeline here.
"""

import asyncio
import sys
from etcd3_rpy import (
    Alarm,
    AsyncClient,
    AsyncKeepAliveStream,
    AsyncWatchStream,
    Client,
    Compare,
    DeleteResponse,
    EtcdCompacted,
    EtcdError,
    EtcdLeaseExpired,
    EtcdUnavailable,
    EtcdWatchCancelled,
    EtcdWatchInterrupted,
    Event,
    GetResponse,
    HashKVResponse,
    KeyValue,
    LeaseGrantResponse,
    LeaseKeepAliveResponse,
    LeaseTimeToLiveResponse,
    Member,
    PutResponse,
    Status,
    TxnOp,
    TxnResponse,
    prefix_range_end,
)


async def use_client(endpoints: list[str], key: bytes, value: bytes) -> bytes:
    async with await AsyncClient.connect(endpoints) as client:
        put_response = await client.kv.put(key, value)
        assert put_response.header.revision >= 0

        read: KeyValue | None = await client.kv.get(key)
        if read is None:
            raise AssertionError("the key must exist after the put")
        return read.value


async def follow_with_resume(
    endpoints: list[str],
    key: bytes,
    count: int,
) -> list[Event]:
    """The resume loop: a break ends the stream with the revision to
    continue from; compaction asks the caller to re-read the state."""
    client = await AsyncClient.connect(endpoints)
    events: list[Event] = []
    revision = 0
    try:
        while len(events) < count:
            try:
                stream: AsyncWatchStream = await client.watch.watch(
                    key, prefix=True, start_revision=revision or None
                )
                async with stream:
                    async for event in stream:
                        events.append(event)
                        if event.kv is not None:
                            revision = event.kv.mod_revision + 1
                        if len(events) >= count:
                            break
            except EtcdWatchInterrupted as exc:
                # The connection broke: continue right after the last
                # delivered change.
                revision = exc.resume_revision
            except EtcdCompacted as exc:
                # The history is gone: re-read the state here and continue
                # from the revision it reports.
                revision = max(exc.compact_revision, 1)
    finally:
        await client.close()
    return events


def follow_sync(endpoints: list[str], key: bytes, count: int) -> list[Event]:
    """The synchronous stream has the same options and the same errors."""
    events: list[Event] = []
    with Client.connect(endpoints) as client:
        try:
            stream = client.watch.watch(key, prev_kv=True)
            for event in stream:
                events.append(event)
                if len(events) >= count:
                    break
        except EtcdWatchInterrupted as exc:
            assert exc.resume_revision >= 0
        except EtcdWatchCancelled as exc:
            assert isinstance(exc.reason, str)
    return events


async def read_prefix_in_pages(
    endpoints: list[str],
    prefix: bytes,
    page_size: int,
) -> list[KeyValue]:
    """Paged reading of a prefix: every page carries `more` and the count
    of the whole range; the pages stay consistent on one revision."""
    client = await AsyncClient.connect(endpoints)
    items: list[KeyValue] = []
    try:
        key = prefix
        end = prefix_range_end(prefix)
        revision = 0
        while True:
            page = await client.kv.get_range(
                key,
                range_end=end,
                limit=page_size,
                revision=revision or None,
                keys_only=True,
            )
            items.extend(page.kvs)
            if not page.more or not page.kvs:
                break
            key = page.kvs[-1].key + b"\x00"
        deleted = await client.kv.delete(key, prefix=False)
        assert deleted.deleted >= 0
        compaction = await client.kv.compact(page.header.revision)
        assert compaction.header.revision >= 0
    finally:
        await client.close()
    return items


def read_prefix_in_pages_sync(endpoints: list[str], prefix: bytes) -> list[KeyValue]:
    """The synchronous KV sub-API takes the same options."""
    items: list[KeyValue] = []
    with Client.connect(endpoints) as client:
        page = client.kv.get_range(prefix, prefix=True, sort_order="DESCEND", limit=10)
        items.extend(page.kvs)
        assert page.count >= len(page.kvs)
    return items


async def transact(endpoints: list[str], key: bytes) -> list[PutResponse]:
    """A conditional write, a nested transaction and the answer of the
    executed branch: isinstance narrows every answer to the same class the
    top-level operations return."""
    client = await AsyncClient.connect(endpoints)
    puts: list[PutResponse] = []
    try:
        response = await client.kv.txn(
            compare=[Compare.value(key, "EQUAL", b"expected")],
            success=[TxnOp.put(key, b"new"), TxnOp.get(key)],
            failure=[TxnOp.get(key)],
        )
        if not response.succeeded:
            response = await client.kv.txn(
                compare=[Compare.version(key, "EQUAL", 0)],
                success=[TxnOp.txn(success=[TxnOp.put(key, b"nested")])],
                failure=[TxnOp.delete(key, prev_kv=True)],
            )
        for op in response.responses:
            if isinstance(op, PutResponse):
                puts.append(op)
            elif isinstance(op, GetResponse):
                assert op.count >= 0
            elif isinstance(op, DeleteResponse):
                assert op.deleted >= 0
            elif isinstance(op, TxnResponse):
                assert isinstance(op.succeeded, bool)
        return puts
    finally:
        await client.close()


def transact_sync(endpoints: list[str], key: bytes) -> bool:
    """The synchronous txn takes the same lists and returns the same
    response."""
    with Client.connect(endpoints) as client:
        response = client.kv.txn(
            compare=[Compare.value(key, "EQUAL", b"expected")],
            success=[TxnOp.put(key, b"sync")],
        )
        assert response.header.revision >= 0
        return response.succeeded


async def hold_registration_alive(
    endpoints: list[str], key: bytes, value: bytes
) -> LeaseTimeToLiveResponse:
    """A registration with a lease: grant, attach, renew in the background,
    stop on a lost lease."""
    client = await AsyncClient.connect(endpoints)
    try:
        grant: LeaseGrantResponse = await client.lease.grant(60)
        await client.kv.put(key, value, lease=grant.id)
        state = await client.lease.time_to_live(grant.id, keys=True)
        if state is None:
            raise EtcdLeaseExpired("NOT_FOUND", "the lease is already gone")
        assert state.granted_ttl >= state.ttl - 1
        assert isinstance(state.keys, list)
        renewals: list[LeaseKeepAliveResponse] = []
        stream: AsyncKeepAliveStream = await client.lease.keep_alive(grant.id)
        try:
            async for renewal in stream:
                renewals.append(renewal)
                if len(renewals) >= 2:
                    break
            await client.lease.refresh(grant.id)
        except EtcdLeaseExpired as exc:
            # etcd reports the lease as gone; the registration must be
            # re-acquired, not retried.
            assert exc.code == "NOT_FOUND"
        finally:
            await stream.aclose()
        gone: LeaseTimeToLiveResponse | None = await client.lease.time_to_live(
            grant.id, keys=False
        )
        if gone is not None:
            await client.lease.revoke(grant.id)
        assert state.ttl >= 0
        return state
    finally:
        await client.close()


def hold_registration_alive_sync(endpoints: list[str], key: bytes) -> bool:
    """The synchronous lease sub-API takes the same arguments."""
    with Client.connect(endpoints) as client:
        grant = client.lease.grant(60)
        stream = client.lease.keep_alive(grant.id, interval=10.0)
        renewed: bool = False
        try:
            for renewal in stream:
                assert renewal.id == grant.id
                renewed = True
                break
        except EtcdLeaseExpired:
            renewed = False
        finally:
            stream.close()
        return renewed


async def cluster_and_maintenance(endpoints: list[str]) -> None:
    """The cluster and maintenance sub-APIs: every new operation, with the
    addressed member spelled as one of the `connect` addresses."""
    address = endpoints[0]
    async with await AsyncClient.connect(endpoints) as client:
        members: list[Member] = await client.cluster.member_list()
        assert members
        added: Member = await client.cluster.member_add(["http://new:2380"], learner=False)
        learner: Member = await client.cluster.member_add(["http://learner:2380"], learner=True)
        assert learner.is_learner
        after_update: list[Member] = await client.cluster.member_update(
            added.id, ["http://moved:2380"]
        )
        assert after_update
        after_promote: list[Member] = await client.cluster.member_promote(learner.id)
        assert after_promote
        remaining: list[Member] = await client.cluster.member_remove(added.id)
        assert remaining

        status: Status = await client.maintenance.status()
        assert status.leader >= 0 and status.errors == []
        addressed: Status = await client.maintenance.status(endpoint=address)
        assert addressed.version.startswith("3.")
        await client.maintenance.defragment(endpoint=address)
        hash_kv: HashKVResponse = await client.maintenance.hash_kv(1, endpoint=address)
        assert hash_kv.compact_revision >= -1
        alarms: list[Alarm] = await client.maintenance.alarms()
        for alarm in alarms:
            name: str = alarm.alarm
            assert isinstance(name, str)
        disarmed: list[Alarm] = await client.maintenance.disarm_alarm()
        if alarms:
            disarmed = await client.maintenance.disarm_alarm(alarm=alarms[0])
        assert isinstance(disarmed, list)
        await client.maintenance.move_leader(members[0].id)
        async for chunk in await client.maintenance.snapshot(endpoint=address):
            assert isinstance(chunk, bytes)


def cluster_and_maintenance_sync(endpoints: list[str]) -> None:
    """The same operations without `await`; the snapshot is an iterator."""
    with Client.connect(endpoints) as client:
        member: Member = client.cluster.member_add(["http://new:2380"], learner=True)
        client.cluster.member_promote(member.id)
        client.cluster.member_remove(member.id)
        status: Status = client.maintenance.status()
        assert status.db_size >= 0
        client.maintenance.defragment()
        hash_kv: HashKVResponse = client.maintenance.hash_kv(1)
        assert hash_kv.hash >= 0
        client.maintenance.disarm_alarm()
        client.maintenance.move_leader(1)
        chunks: list[bytes] = list(client.maintenance.snapshot())
        assert all(isinstance(chunk, bytes) for chunk in chunks)


async def connect_over_tls(endpoint: str) -> bytes:
    """The TLS arguments of `connect`: the paths take str or PathLike,
    `server_name` overrides the verified name, and the certificate-only
    user management goes through `user_add` without a password."""
    from pathlib import Path

    async with await AsyncClient.connect(
        [endpoint],
        ca_cert=Path("ca.pem"),
        cert="client.pem",
        key=Path("client-key.pem"),
        server_name="etcd.internal",
    ) as client:
        await client.kv.put(b"tls/ready", b"1")
        read: KeyValue | None = await client.kv.get(b"tls/ready")
        if read is None:
            raise AssertionError("the key must exist after the put")
        return read.value


def connect_over_tls_sync(endpoint: str) -> None:
    """The sync twin: the same arguments, the same certificate-only user."""
    from pathlib import Path

    with Client.connect(
        [endpoint],
        ca_cert=Path("ca.pem"),
        cert="client.pem",
        key="client-key.pem",
    ) as client:
        # A user that can only log in with a certificate.
        client.auth.user_add("certuser")
        client.auth.user_grant_role("certuser", "writer")


async def manage_access_store(endpoint: str) -> None:
    """The Auth sub-API with credentials at connect: the manager enables
    authentication, adds a user and a role, reads the stored permission.
    Nothing here talks to a real etcd; the goal is the typed surface."""
    from etcd3_rpy import (
        AsyncClient,
        AuthResponse,
        Permission,
        RoleGetResponse,
        UserGetResponse,
    )

    async with await AsyncClient.connect(
        [endpoint], user="root", password="rootpw"
    ) as root_client:
        enabled: AuthResponse = await root_client.auth.enable()
        assert enabled.header.revision >= 0
        added: AuthResponse = await root_client.auth.user_add("app", "appw")
        assert added.header.revision >= 0
        await root_client.auth.role_add("writer")
        await root_client.auth.role_grant_permission(
            "writer", b"w/", "READWRITE", prefix=True
        )
        await root_client.auth.role_grant_permission(
            "writer", b"w/", "READWRITE", range_end=b"w0"
        )
        await root_client.auth.user_grant_role("app", "writer")
        user: UserGetResponse = await root_client.auth.user_get("app")
        roles: list[str] = user.roles
        assert roles == ["writer"]
        role: RoleGetResponse = await root_client.auth.role_get("writer")
        perms: list[Permission] = role.permissions
        for perm in perms:
            kind: str = perm.perm_type
            key: bytes = perm.key
            end: bytes = perm.range_end
            assert isinstance(kind, str) and isinstance(key, bytes)
        names: list[str] = await root_client.auth.user_list()
        assert "root" in names


def manage_access_store_sync(endpoint: str) -> None:
    """The sync twin of the Auth sub-API."""
    from etcd3_rpy import AuthResponse, Client, Permission

    with Client.connect([endpoint], user="root", password="rootpw") as root:
        disabled: AuthResponse = root.auth.disable()
        assert disabled.header.revision >= 0
        names: list[str] = root.auth.user_list()
        assert isinstance(names, list)
        role: Permission | None = None
        perms = root.auth.role_get("writer").permissions
        if perms:
            role = perms[0]
            assert isinstance(role.key, bytes)



def migrate_from_etcd3_py(host: str, port: int) -> None:
    """The etcd3-py migration: one import line, then the old API.

    The sync and async forms, the utilities and the ``Err*`` tree, all
    bounded: against no etcd at all each call fails fast and the
    handlers catch it under both names.
    """
    from etcd3_rpy.compat import etcd3_py as old

    client = old.Client(host, port)
    try:
        client.put("typing/etcd3-py", "v")
        read = client.range("typing/etcd3-py")
        assert read.count >= 0
        if read.kvs is not None:
            value: bytes = read.kvs[0].value
            assert isinstance(value, bytes)
        assert "kvs" in read or "kvs" not in read

        txn = client.Txn()
        committed = txn.If(txn.key("typing/etcd3-py").value == "v").Then(txn.put("typing/etcd3-py", "w")).commit()
        assert committed.succeeded is True or "succeeded" not in committed

        watcher = client.Watcher(key="typing/etcd3-py", max_retries=1)
        watcher.onEvent(lambda event: None)
        watcher.watch_once(timeout=0.2)

        lease = client.Lease(5)
        lease.grant()
        lease.keepalive()
        lease.cancel_keepalive()
        lease.revoke()

        lock = client.Lock("typing-lock", lock_ttl=30)
        acquired = lock.acquire(timeout=0.2)
        if acquired is not None and lock.is_acquired:
            lock.release()

        status = client.status()
        assert isinstance(status.version, str)
        version = client.version()
        assert isinstance(version.etcdserver, str)
        members = client.member_list()
        assert members.header.revision >= 0
    except old.errors.ErrCompacted:
        pass
    except old.errors.ConnectionFailedError:
        pass
    finally:
        client.close()

    # The same error caught the old way and the native way.
    dead = old.Client(host, 1)
    try:
        dead.status()
    except old.errors.ConnectionFailedError:
        pass
    dead2 = old.Client(host, 1)
    try:
        dead2.status()
    except EtcdUnavailable:
        pass


async def migrate_from_etcd3_py_async(host: str, port: int) -> None:
    """The etcd3-py async migration: the AioClient surface."""
    from etcd3_rpy.compat import etcd3_py as old

    aio = old.AioClient(host, port)
    async with aio:
        await aio.put("typing/etcd3-py-async", "v")
        read = await aio.range("typing/etcd3-py-async")
        assert read.count >= 0
        version = await aio.version()
        assert isinstance(version.etcdserver, str)
        stream = aio.watch_create(key="typing/etcd3-py-async")
        async with stream:
            first = await stream.__anext__()
            assert first.created is True
        chunks = [chunk.blob async for chunk in aio.snapshot()]
        assert isinstance(chunks, list)
    try:
        await aio.status()
    except EtcdUnavailable:
        pass


def migrate_from_python_etcd3(host: str, port: int) -> None:
    """The python-etcd3 migration: one import line, then the old API.

    Every operation stays bounded: against no etcd at all each call
    fails fast, and the handlers below catch it under both names.
    """
    from etcd3_rpy.compat import python_etcd3 as etcd3

    client = etcd3.client(host=host, port=port)
    try:
        value, metadata = client.get("/typing/compat")
        if value is not None and metadata is not None:
            assert isinstance(metadata.key, bytes)
            assert metadata.response_header is not None
        client.put("/typing/compat", b"v")
        replaced: bool = client.replace("/typing/compat", b"v", b"w")
        assert isinstance(replaced, bool)
        succeeded, responses = client.transaction(
            compare=[client.transactions.value("/typing/compat") == b"w"],
            success=[client.transactions.put("/typing/compat", b"again")],
            failure=[],
        )
        assert isinstance(succeeded, bool)
        assert isinstance(responses[0].response_put.header.revision, int)

        events, cancel = client.watch("/typing/compat")
        cancel()
        one_event = client.watch_once("/typing/compat", timeout=0.5)

        lease = client.lease(30)
        renewals = lease.refresh()
        assert renewals[0].ID == lease.id

        lock = client.lock("/typing/lock", ttl=30)
        acquired: bool = lock.acquire(timeout=0.5)
        assert isinstance(acquired, bool)
        if acquired:
            lock.release()

        member = next(iter(client.members), None)
        assert member is None or isinstance(member.id, int)

        st = client.status()
        assert st.leader is None or isinstance(st.leader.id, int)

        for name in (
            etcd3.exceptions.ConnectionFailedError,
            etcd3.exceptions.WatchTimedOut,
        ):
            assert issubclass(name, etcd3.Etcd3Exception)
            assert issubclass(name, EtcdError)
    except etcd3.exceptions.ConnectionFailedError:
        pass
    finally:
        client.close()

    # The same error caught the old way and the native way.
    dead = etcd3.client(host=host, port=1)
    try:
        dead.get("/typing/compat")
    except etcd3.exceptions.ConnectionFailedError:
        pass
    dead2 = etcd3.client(host=host, port=1)
    try:
        dead2.status()
    except EtcdUnavailable:
        pass


def main() -> None:
    # The file is a type-checking fixture; running it only proves the
    # stubs install and import. No etcd is implied at these addresses.
    try:
        value = asyncio.run(use_client(["http://127.0.0.1:2379"], b"typing/key", b"v"))
        assert isinstance(value, bytes)
        asyncio.run(follow_with_resume(["http://127.0.0.1:2379"], b"typing/key", 0))
        follow_sync(["http://127.0.0.1:2379"], b"typing/key", 0)
        asyncio.run(read_prefix_in_pages(["http://127.0.0.1:2379"], b"typing/", 10))
        read_prefix_in_pages_sync(["http://127.0.0.1:2379"], b"typing/")
        asyncio.run(transact(["http://127.0.0.1:2379"], b"typing/txn"))
        transact_sync(["http://127.0.0.1:2379"], b"typing/txn")
        asyncio.run(
            hold_registration_alive(["http://127.0.0.1:2379"], b"typing/lease", b"v")
        )
        hold_registration_alive_sync(["http://127.0.0.1:2379"], b"typing/lease")
        asyncio.run(manage_access_store("http://127.0.0.1:2379"))
        manage_access_store_sync("http://127.0.0.1:2379")
        asyncio.run(cluster_and_maintenance(["http://127.0.0.1:2379"]))
        cluster_and_maintenance_sync(["http://127.0.0.1:2379"])
        migrate_from_python_etcd3("127.0.0.1", 2379)
        migrate_from_etcd3_py("127.0.0.1", 2379)
        asyncio.run(migrate_from_etcd3_py_async("127.0.0.1", 2379))
        if "--tls" in sys.argv:
            asyncio.run(connect_over_tls("https://127.0.0.1:2379"))
            connect_over_tls_sync("https://127.0.0.1:2379")
    except EtcdError:
        pass


if __name__ == "__main__":
    main()
