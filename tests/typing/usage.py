"""How a user writes etcd3-rpy: fully annotated, mypy-strict clean.

This file is part of the mypy run in `make ci`; a stub that loses a type
("Returning Any") fails the pipeline here.
"""

import asyncio
from etcd3_rpy import (
    AsyncClient,
    AsyncWatchStream,
    Client,
    EtcdCompacted,
    EtcdError,
    EtcdWatchCancelled,
    EtcdWatchInterrupted,
    Event,
    KeyValue,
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
    except EtcdError:
        pass


if __name__ == "__main__":
    main()
