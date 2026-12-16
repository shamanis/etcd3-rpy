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


def main() -> None:
    # The file is a type-checking fixture; running it only proves the
    # stubs install and import. No etcd is implied at these addresses.
    try:
        value = asyncio.run(use_client(["http://127.0.0.1:2379"], b"typing/key", b"v"))
        assert isinstance(value, bytes)
        asyncio.run(follow_with_resume(["http://127.0.0.1:2379"], b"typing/key", 0))
        follow_sync(["http://127.0.0.1:2379"], b"typing/key", 0)
    except EtcdError:
        pass


if __name__ == "__main__":
    main()
