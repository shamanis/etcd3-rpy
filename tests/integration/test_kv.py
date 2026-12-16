"""KV operations against a real etcd: both clients, byte fidelity, the
lazy connect, closing and the argument checks; write options, ranged
reads with paging and sorting, revisioned reads, compaction, deletion."""

import asyncio
import json
import threading
import urllib.request
from uuid import uuid4

import pytest

from etcd3_rpy import (
    AsyncClient,
    Client,
    EtcdInvalidArgument,
    EtcdLeaseExpired,
    EtcdRequestError,
    EtcdRuntimeError,
    EtcdUnavailable,
    prefix_range_end,
)

pytestmark = pytest.mark.integration


def a_key() -> bytes:
    return f"kv/{uuid4().hex}".encode()


def a_prefix() -> bytes:
    return f"kv/ranged/{uuid4().hex}/".encode()


def grant_lease(etcd_url: str, ttl: int = 120) -> int:
    """Grant a lease through the etcd JSON gateway; the KV tests need only
    its identifier."""
    body = json.dumps({"TTL": ttl}).encode()
    request = urllib.request.Request(
        f"{etcd_url}/v3/lease/grant",
        data=body,
        headers={"Content-Type": "application/json"},
        method="POST",
    )
    with urllib.request.urlopen(request, timeout=10) as response:
        return int(json.loads(response.read())["ID"])


def test_put_and_get_async(etcd_url: str) -> None:
    async def scenario() -> None:
        async with await AsyncClient.connect([etcd_url]) as client:
            key = a_key()
            response = await client.kv.put(key, b"hello")
            assert response.header.revision > 0
            assert response.header.member_id > 0

            pair = await client.kv.get(key)
            assert pair is not None
            assert pair.key == key
            assert pair.value == b"hello"
            assert pair.mod_revision >= pair.create_revision > 0
            assert pair.version == 1
            assert pair.lease == 0

            assert await client.kv.get(b"kv/" + key) is None

    asyncio.run(scenario())


def test_put_and_get_sync(etcd_url: str) -> None:
    with Client.connect([etcd_url]) as client:
        key = a_key()
        client.kv.put(key, b"sync")
        pair = client.kv.get(key)
        assert pair is not None
        assert pair.value == b"sync"
        assert pair.key == key


def test_arbitrary_bytes_survive(etcd_url: str) -> None:
    payload = bytes(range(256)) + b"\x00 tail"

    async def scenario() -> None:
        async with await AsyncClient.connect([etcd_url]) as client:
            key = a_key()
            await client.kv.put(key, payload)
            pair = await client.kv.get(key)
            assert pair is not None
            assert pair.value == payload

    asyncio.run(scenario())


def test_arbitrary_bytes_survive_sync(etcd_url: str) -> None:
    payload = b"\x00\xff\xfe binary \n\r"
    with Client.connect([etcd_url]) as client:
        key = a_key()
        client.kv.put(key, payload)
        pair = client.kv.get(key)
        assert pair is not None
        assert pair.value == payload


def test_connect_forms(etcd_url: str) -> None:
    # Both spellings work: `async with await ...` and a plain await first.
    async def scenario() -> None:
        client = await AsyncClient.connect([etcd_url])
        async with client:
            await client.kv.put(a_key(), b"x")

    asyncio.run(scenario())


def test_lazy_connect_reports_on_the_first_operation() -> None:
    # No etcd on this port: connect succeeds, the first call reports.
    from etcd3_rpy import EtcdUnavailable

    dead = "http://127.0.0.1:1"

    async def scenario() -> None:
        client = await AsyncClient.connect([dead])
        with pytest.raises(EtcdUnavailable):
            await asyncio.wait_for(client.kv.get(b"k"), 15)

    asyncio.run(asyncio.wait_for(scenario(), 30))


def test_closed_client_refuses_operations(etcd_url: str) -> None:
    client = Client.connect([etcd_url])
    client.close()
    # Closing twice is harmless.
    client.close()
    with pytest.raises(EtcdRuntimeError, match="closed"):
        client.kv.get(b"k")


def test_closed_async_client_refuses_operations(etcd_url: str) -> None:
    async def scenario() -> None:
        client = await AsyncClient.connect([etcd_url])
        await client.close()
        with pytest.raises(EtcdRuntimeError, match="closed"):
            await client.kv.get(b"k")

    asyncio.run(scenario())


def test_empty_key_is_invalid_argument(etcd_url: str) -> None:
    async def scenario() -> None:
        async with await AsyncClient.connect([etcd_url]) as client:
            with pytest.raises(EtcdInvalidArgument):
                await client.kv.put(b"", b"v")
            with pytest.raises(EtcdInvalidArgument):
                await client.kv.get(b"")

    asyncio.run(scenario())
    with Client.connect([etcd_url]) as client:
        with pytest.raises(EtcdInvalidArgument):
            client.kv.put(b"", b"v")
        with pytest.raises(EtcdInvalidArgument):
            client.kv.get(b"")


def test_empty_endpoints_are_invalid_argument() -> None:
    async def scenario() -> None:
        with pytest.raises(EtcdInvalidArgument):
            await AsyncClient.connect([])

    asyncio.run(scenario())
    with pytest.raises(EtcdInvalidArgument):
        Client.connect([])


def test_sync_client_concurrent_threads(etcd_url: str) -> None:
    # The sync client serves several Python threads at once.
    errors: list[Exception] = []

    def work(index: int) -> None:
        try:
            with Client.connect([etcd_url]) as client:
                key = f"kv/threaded/{index}".encode()
                client.kv.put(key, str(index).encode())
                pair = client.kv.get(key)
                assert pair is not None
                assert pair.value == str(index).encode()
        except Exception as err:  # noqa: BLE001 - collected for the assert
            errors.append(err)

    threads = [threading.Thread(target=work, args=(i,)) for i in range(8)]
    for thread in threads:
        thread.start()
    for thread in threads:
        thread.join(30)
    assert not errors, errors


# --- Write options: prev_kv, ignore_value, ignore_lease, lease (4.1) ---


def test_put_prev_kv(etcd_url: str) -> None:
    async def scenario() -> None:
        async with await AsyncClient.connect([etcd_url]) as client:
            key = a_key()
            # A fresh key has no previous pair.
            first = await client.kv.put(key, b"one", prev_kv=True)
            assert first.prev_kv is None

            second = await client.kv.put(key, b"two", prev_kv=True)
            assert second.prev_kv is not None
            assert second.prev_kv.value == b"one"
            assert second.prev_kv.mod_revision < second.header.revision

            # Without the flag the response carries no previous pair.
            third = await client.kv.put(key, b"three")
            assert third.prev_kv is None

    asyncio.run(scenario())


def test_put_ignore_value_keeps_the_stored_value(etcd_url: str) -> None:
    async def scenario() -> None:
        async with await AsyncClient.connect([etcd_url]) as client:
            key = a_key()
            await client.kv.put(key, b"keep me")

            updated = await client.kv.put(key, b"", ignore_value=True)
            pair = await client.kv.get(key)
            assert pair is not None
            assert pair.value == b"keep me"
            assert pair.version == 2
            assert pair.mod_revision == updated.header.revision

    asyncio.run(scenario())


def test_put_ignore_value_rejections(etcd_url: str) -> None:
    async def scenario() -> None:
        async with await AsyncClient.connect([etcd_url]) as client:
            key = a_key()
            # A value passed together with ignore_value is a caller bug
            # rejected before anything is sent.
            with pytest.raises(EtcdInvalidArgument):
                await client.kv.put(key, b"v", ignore_value=True)

            # On a missing key etcd refuses the update.
            with pytest.raises(EtcdRequestError) as excinfo:
                await client.kv.put(a_key(), b"", ignore_value=True)
            assert excinfo.value.code == "INVALID_ARGUMENT"

    asyncio.run(scenario())
    # The argument check does not need etcd at all.
    dead = Client.connect(["http://127.0.0.1:1"])
    with pytest.raises(EtcdInvalidArgument):
        dead.kv.put(b"k", b"v", ignore_value=True)


def test_put_lease_binds_the_key(etcd_url: str) -> None:
    async def scenario() -> None:
        lease = grant_lease(etcd_url)
        async with await AsyncClient.connect([etcd_url]) as client:
            key = a_key()
            await client.kv.put(key, b"leased", lease=lease)
            pair = await client.kv.get(key)
            assert pair is not None
            assert pair.lease == lease

            # Without a lease the key stays lease-free.
            free = a_key()
            await client.kv.put(free, b"free")
            pair = await client.kv.get(free)
            assert pair is not None
            assert pair.lease == 0

            # A lease that does not exist is the loss of a lease, and the
            # key is not written.
            missing = a_key()
            with pytest.raises(EtcdLeaseExpired) as excinfo:
                await client.kv.put(missing, b"v", lease=1234567890123456789)
            assert isinstance(excinfo.value, EtcdRequestError)
            assert excinfo.value.code == "NOT_FOUND"
            assert await client.kv.get(missing) is None

    asyncio.run(scenario())


def test_put_lease_argument_checks(etcd_url: str) -> None:
    async def scenario() -> None:
        async with await AsyncClient.connect([etcd_url]) as client:
            with pytest.raises(EtcdInvalidArgument):
                await client.kv.put(a_key(), b"v", lease=-1)
            with pytest.raises(EtcdInvalidArgument):
                await client.kv.put(a_key(), b"v", lease=5, ignore_lease=True)

    asyncio.run(scenario())


# --- Ranged reads: selectors, paging, sorting, shapes (4.2, 4.3) ---


def test_get_range_selectors(etcd_url: str) -> None:
    async def scenario() -> None:
        async with await AsyncClient.connect([etcd_url]) as client:
            prefix = a_prefix()
            inside = [prefix + f"{i}".encode() for i in range(4)]
            for i, key in enumerate(inside):
                await client.kv.put(key, f"v{i}".encode())
            outside = [a_key(), a_key()]
            for key in outside:
                await client.kv.put(key, b"x")

            # Prefix.
            page = await client.kv.get_range(prefix, prefix=True)
            assert [kv.key for kv in page.kvs] == inside
            assert page.count == 4
            assert not page.more

            # Half-open range [prefix, prefix + b"2").
            page = await client.kv.get_range(prefix, range_end=prefix + b"2")
            assert [kv.key for kv in page.kvs] == inside[:2]

            # One key: the same pair the point read returns.
            page = await client.kv.get_range(inside[1])
            assert [kv.key for kv in page.kvs] == [inside[1]]
            single = await client.kv.get(inside[1])
            assert single is not None
            assert page.kvs[0] == single

            # All keys from the key: the zero byte as the range end.
            page = await client.kv.get_range(inside[2], range_end=b"\x00")
            keys = {kv.key for kv in page.kvs}
            assert inside[2] in keys and inside[3] in keys
            assert inside[0] not in keys and all(k not in keys for k in outside)

            # Everything: the zero byte twice.
            page = await client.kv.get_range(b"\x00", range_end=b"\x00")
            keys = {kv.key for kv in page.kvs}
            assert set(inside) <= keys

            # An empty range is not an error.
            page = await client.kv.get_range(a_key())
            assert page.kvs == []
            assert page.count == 0
            assert not page.more

    asyncio.run(scenario())


def test_get_range_limit_and_paging(etcd_url: str) -> None:
    async def scenario() -> None:
        async with await AsyncClient.connect([etcd_url]) as client:
            prefix = a_prefix()
            inside = [prefix + f"{i}".encode() for i in range(7)]
            for i, key in enumerate(inside):
                await client.kv.put(key, f"v{i}".encode())

            page = await client.kv.get_range(prefix, prefix=True, limit=3)
            assert [kv.key for kv in page.kvs] == inside[:3]
            assert page.count == 7  # the whole range, not the page
            assert page.more

            # Page through with the zero-byte successor; the union is the
            # whole range without gaps or duplicates.
            seen: list[bytes] = []
            key = prefix
            while True:
                page = await client.kv.get_range(
                    key, range_end=prefix + b"z", limit=3
                )
                seen.extend(kv.key for kv in page.kvs)
                if not page.more or not page.kvs:
                    break
                key = page.kvs[-1].key + b"\x00"
            assert seen == inside

    asyncio.run(scenario())


def test_get_range_pages_stay_on_one_revision(etcd_url: str) -> None:
    async def scenario() -> None:
        async with await AsyncClient.connect([etcd_url]) as client:
            prefix = a_prefix()
            first = [prefix + f"{i}".encode() for i in range(4)]
            for i, key in enumerate(first):
                await client.kv.put(key, f"v{i}".encode())
            snapshot = await client.kv.get_range(prefix, prefix=True, limit=1)
            revision = snapshot.header.revision

            # New keys appear while the pages are being read; the pages
            # requested at the same revision never see them.
            late = prefix + b"9"
            await client.kv.put(late, b"late")
            assert await client.kv.get(late) is not None

            seen: list[bytes] = []
            key = prefix
            while True:
                page = await client.kv.get_range(
                    key, range_end=prefix + b"z", limit=2, revision=revision
                )
                seen.extend(kv.key for kv in page.kvs)
                if not page.more or not page.kvs:
                    break
                key = page.kvs[-1].key + b"\x00"
            assert seen == first

    asyncio.run(scenario())


def test_prefix_pages_match_the_explicit_range(etcd_url: str) -> None:
    async def scenario() -> None:
        async with await AsyncClient.connect([etcd_url]) as client:
            # A prefix whose keys cross the 0xFF boundary.
            prefix = f"kv/px/{uuid4().hex}/".encode()
            inside = [prefix + bytes([0xFF, i]) for i in range(3)]
            inside += [prefix + b"plain"]
            for i, key in enumerate(inside):
                await client.kv.put(key, f"v{i}".encode())

            by_prefix = await client.kv.get_range(prefix, prefix=True)
            by_range = await client.kv.get_range(
                prefix, range_end=prefix_range_end(prefix)
            )
            assert [kv.key for kv in by_prefix.kvs] == [kv.key for kv in by_range.kvs]
            assert set(kv.key for kv in by_prefix.kvs) == set(inside)

    asyncio.run(scenario())


def test_prefix_range_end_shapes(etcd_url: str) -> None:
    assert prefix_range_end(b"abc") == b"abd"
    assert prefix_range_end(b"ab\xff") == b"ac"
    assert prefix_range_end(b"\xff") == b"\x00"
    with pytest.raises(EtcdInvalidArgument):
        prefix_range_end(b"")


def test_get_range_sorting(etcd_url: str) -> None:
    async def scenario() -> None:
        async with await AsyncClient.connect([etcd_url]) as client:
            prefix = a_prefix()
            inside = [prefix + f"{i}".encode() for i in range(5)]
            for i, key in enumerate(inside):
                await client.kv.put(key, f"v{i}".encode())

            # Descending by key, the whole range.
            page = await client.kv.get_range(
                prefix, prefix=True, sort_order="DESCEND", sort_target="KEY"
            )
            assert [kv.key for kv in page.kvs] == list(reversed(inside))

            # etcd sorts the whole range before applying the limit: the
            # descending read with a limit returns the greatest keys.
            page = await client.kv.get_range(
                prefix, prefix=True, sort_order="DESCEND", sort_target="KEY", limit=2
            )
            assert [kv.key for kv in page.kvs] == list(reversed(inside))[:2]

            # Descending by modification revision: the last written first.
            page = await client.kv.get_range(
                prefix, prefix=True, sort_order="DESCEND", sort_target="MOD"
            )
            mods = [kv.mod_revision for kv in page.kvs]
            assert mods == sorted(mods, reverse=True)

            # An unknown name is a caller bug, not a server round trip.
            with pytest.raises(EtcdInvalidArgument):
                await client.kv.get_range(prefix, prefix=True, sort_order="DOWN")

    asyncio.run(scenario())


def test_get_range_keys_only_and_count_only(etcd_url: str) -> None:
    async def scenario() -> None:
        async with await AsyncClient.connect([etcd_url]) as client:
            prefix = a_prefix()
            inside = [prefix + f"{i}".encode() for i in range(3)]
            for i, key in enumerate(inside):
                await client.kv.put(key, b"payload")

            page = await client.kv.get_range(prefix, prefix=True, keys_only=True)
            assert [kv.key for kv in page.kvs] == inside
            assert all(kv.value == b"" for kv in page.kvs)
            assert all(kv.mod_revision > 0 for kv in page.kvs)

            page = await client.kv.get_range(prefix, prefix=True, count_only=True)
            assert page.kvs == []
            assert page.count == 3

    asyncio.run(scenario())


def test_get_range_serializable_read(etcd_url: str) -> None:
    async def scenario() -> None:
        async with await AsyncClient.connect([etcd_url]) as client:
            key = a_key()
            await client.kv.put(key, b"v")
            page = await client.kv.get_range(key, serializable=True)
            assert [kv.value for kv in page.kvs] == [b"v"]
            pair = await client.kv.get(key, serializable=True)
            assert pair is not None
            assert pair.value == b"v"

    asyncio.run(scenario())


def test_get_range_revision_filters(etcd_url: str) -> None:
    async def scenario() -> None:
        async with await AsyncClient.connect([etcd_url]) as client:
            prefix = a_prefix()
            early = prefix + b"a"
            await client.kv.put(early, b"v")
            late_keys = [prefix + f"{i}".encode() for i in range(1, 3)]
            for key in late_keys:
                await client.kv.put(key, b"v")

            first = await client.kv.get(early)
            assert first is not None
            boundary = first.mod_revision + 1

            page = await client.kv.get_range(
                prefix,
                prefix=True,
                min_mod_revision=boundary,
                max_mod_revision=boundary + 10,
            )
            assert set(kv.key for kv in page.kvs) == set(late_keys)
            # The count stays the whole range regardless of the filter.
            assert page.count == 3

            with pytest.raises(EtcdInvalidArgument):
                await client.kv.get_range(prefix, prefix=True, min_mod_revision=-1)

    asyncio.run(scenario())


# --- Revisioned reads and compaction (4.4) ---


def test_get_at_revision(etcd_url: str) -> None:
    async def scenario() -> None:
        async with await AsyncClient.connect([etcd_url]) as client:
            key = a_key()
            await client.kv.put(key, b"old")
            first = await client.kv.get(key)
            assert first is not None
            revision = first.mod_revision

            await client.kv.put(key, b"new")

            pair = await client.kv.get(key, revision=revision)
            assert pair is not None
            assert pair.value == b"old"
            assert pair.mod_revision == revision

            page = await client.kv.get_range(key, revision=revision)
            assert [kv.value for kv in page.kvs] == [b"old"]

            with pytest.raises(EtcdInvalidArgument):
                await client.kv.get(key, revision=0)

    asyncio.run(scenario())


def test_compact_and_refusals(etcd_url: str) -> None:
    async def scenario() -> None:
        async with await AsyncClient.connect([etcd_url]) as client:
            key = a_key()
            await client.kv.put(key, b"v")
            current = await client.kv.get(key)
            assert current is not None
            revision = current.mod_revision

            # The store revision does not move; the boundary stays readable.
            response = await client.kv.compact(revision)
            assert response.header.revision == revision
            pair = await client.kv.get(key, revision=revision)
            assert pair is not None

            # Below the boundary everything is refused with OUT_OF_RANGE.
            with pytest.raises(EtcdRequestError) as excinfo:
                await client.kv.get(key, revision=revision - 1)
            assert excinfo.value.code == "OUT_OF_RANGE"
            with pytest.raises(EtcdRequestError) as excinfo:
                await client.kv.compact(revision)
            assert excinfo.value.code == "OUT_OF_RANGE"
            with pytest.raises(EtcdRequestError) as excinfo:
                await client.kv.compact(revision - 1)
            assert excinfo.value.code == "OUT_OF_RANGE"

            # A future revision is refused immediately, without waiting.
            with pytest.raises(EtcdRequestError) as excinfo:
                await client.kv.get(key, revision=revision + 1000)
            assert excinfo.value.code == "OUT_OF_RANGE"
            with pytest.raises(EtcdRequestError) as excinfo:
                await client.kv.compact(revision + 1000)
            assert excinfo.value.code == "OUT_OF_RANGE"

            with pytest.raises(EtcdInvalidArgument):
                await client.kv.compact(0)

            # The physical form of a fresh revision answers the same way;
            # compacting again at `revision` was refused above, so take a
            # new one.
            await client.kv.put(a_key(), b"next")
            store = await client.kv.get_range(
                b"\x00", range_end=b"\x00", count_only=True
            )
            response = await client.kv.compact(store.header.revision, physical=True)
            assert response.header.revision == store.header.revision

    asyncio.run(scenario())


# --- Argument checks do not reach the network (4.3) ---


def test_argument_checks_do_not_reach_the_network() -> None:
    dead = "http://127.0.0.1:1"

    async def scenario() -> None:
        client = await AsyncClient.connect([dead])
        checks = [
            lambda: client.kv.get(b""),
            lambda: client.kv.get_range(b"", prefix=True),
            lambda: client.kv.get_range(b"k", range_end=b"k"),
            lambda: client.kv.get_range(b"k", prefix=True, range_end=b"z"),
            lambda: client.kv.get_range(b"k", limit=-1),
            lambda: client.kv.get_range(b"k", revision=0),
            lambda: client.kv.delete(b"k", range_end=b"k"),
            lambda: client.kv.compact(0),
            lambda: client.kv.get(b"k", revision=-1),
        ]
        for check in checks:
            with pytest.raises(EtcdInvalidArgument):
                await check()
        await client.close()

    asyncio.run(asyncio.wait_for(scenario(), 30))
    # And nothing was sent: a working client against a dead etcd would
    # report EtcdUnavailable on the first real operation.
    async def real_call_fails_with_unavailable() -> None:
        client = await AsyncClient.connect([dead])
        with pytest.raises(EtcdUnavailable):
            await asyncio.wait_for(client.kv.get(b"k"), 15)
        await client.close()

    asyncio.run(asyncio.wait_for(real_call_fails_with_unavailable(), 30))


# --- Deletion (4.5) ---


def test_delete_one_and_missing(etcd_url: str) -> None:
    async def scenario() -> None:
        async with await AsyncClient.connect([etcd_url]) as client:
            key = a_key()
            await client.kv.put(key, b"v")

            response = await client.kv.delete(key)
            assert response.deleted == 1
            assert await client.kv.get(key) is None

            # A missing key is not an error and does not move the store.
            before = await client.kv.get(key)
            store = await client.kv.get_range(b"\x00", range_end=b"\x00", count_only=True)
            response = await client.kv.delete(key)
            assert response.deleted == 0
            assert await client.kv.get(key) is None
            after = await client.kv.get_range(b"\x00", range_end=b"\x00", count_only=True)
            assert after.count == store.count
            assert before is None

    asyncio.run(scenario())


def test_delete_range_returns_prev_kvs(etcd_url: str) -> None:
    async def scenario() -> None:
        async with await AsyncClient.connect([etcd_url]) as client:
            prefix = a_prefix()
            inside = [prefix + f"{i}".encode() for i in range(3)]
            for i, key in enumerate(inside):
                await client.kv.put(key, f"v{i}".encode())

            response = await client.kv.delete(prefix, prefix=True, prev_kv=True)
            assert response.deleted == 3
            assert [kv.key for kv in response.prev_kvs] == inside
            assert [kv.value for kv in response.prev_kvs] == [b"v0", b"v1", b"v2"]
            page = await client.kv.get_range(prefix, prefix=True)
            assert page.kvs == []

            # Without the flag no previous pairs come back.
            await client.kv.put(inside[0], b"again")
            response = await client.kv.delete(inside[0])
            assert response.deleted == 1
            assert response.prev_kvs == []

    asyncio.run(scenario())


# NOTE: keep this last in the file - it wipes the whole store.
def test_delete_all_keys(etcd_url: str) -> None:
    async def scenario() -> None:
        async with await AsyncClient.connect([etcd_url]) as client:
            markers = [a_key() for _ in range(3)]
            for key in markers:
                await client.kv.put(key, b"gone")

            response = await client.kv.delete(b"\x00", range_end=b"\x00")
            assert response.deleted >= 3
            for key in markers:
                assert await client.kv.get(key) is None

    asyncio.run(scenario())


# --- The synchronous KV sub-API (4.5) ---


def test_sync_kv_operations_match_async(etcd_url: str) -> None:
    prefix = a_prefix()
    with Client.connect([etcd_url]) as client:
        put = client.kv.put(prefix + b"a", b"v1", prev_kv=True)
        assert put.prev_kv is None

        pair = client.kv.get(prefix + b"a")
        assert pair is not None
        assert pair.value == b"v1"

        client.kv.put(prefix + b"b", b"v2")
        page = client.kv.get_range(prefix, prefix=True, limit=1)
        assert [kv.key for kv in page.kvs] == [prefix + b"a"]
        assert page.count == 2 and page.more

        response = client.kv.delete(prefix, prefix=True, prev_kv=True)
        assert response.deleted == 2
        assert [kv.key for kv in response.prev_kvs] == [prefix + b"a", prefix + b"b"]

        store = client.kv.get_range(b"\x00", range_end=b"\x00", count_only=True)
        compaction = client.kv.compact(store.header.revision)
        assert compaction.header.revision == store.header.revision


def test_sync_get_range_works_under_a_busy_gil(etcd_url: str) -> None:
    prefix = a_prefix()
    with Client.connect([etcd_url]) as client:
        for i in range(20):
            client.kv.put(prefix + f"{i}".encode(), b"v")

        stop = threading.Event()
        iterations = [0]

        def busy() -> None:
            while not stop.is_set():
                iterations[0] += 1

        result: dict[str, object] = {}

        def read() -> None:
            result["page"] = client.kv.get_range(prefix, prefix=True, limit=20)

        busy_thread = threading.Thread(target=busy)
        read_thread = threading.Thread(target=read)
        busy_thread.start()
        read_thread.start()
        read_thread.join(30)
        assert not read_thread.is_alive(), "the sync read did not finish"
        page = result["page"]
        assert page.count == 20
        assert len(page.kvs) == 20
        stop.set()
        busy_thread.join(5)
        assert iterations[0] > 0

    asyncio.run(asyncio.sleep(0))
