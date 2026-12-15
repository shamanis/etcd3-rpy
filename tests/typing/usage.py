"""How a user writes etcd3-rpy: fully annotated, mypy-strict clean.

This file is part of the mypy run in `make ci`; a stub that loses a type
("Returning Any") fails the pipeline here.
"""

import asyncio
from etcd3_rpy import AsyncClient, AsyncWatchStream, EtcdError, Event, KeyValue


async def use_client(endpoints: list[str], key: bytes, value: bytes) -> bytes:
    async with await AsyncClient.connect(endpoints) as client:
        put_response = await client.kv.put(key, value)
        assert put_response.header.revision >= 0

        read: KeyValue | None = await client.kv.get(key)
        if read is None:
            raise AssertionError("the key must exist after the put")
        return read.value


async def follow_stream(endpoints: list[str], key: bytes, count: int) -> list[Event]:
    client = await AsyncClient.connect(endpoints)
    try:
        stream: AsyncWatchStream = await client.watch.watch(key)
        async with stream:
            events: list[Event] = []
            async for event in stream:
                events.append(event)
                if len(events) >= count:
                    return events
            return events
    finally:
        await client.close()


def main() -> None:
    # The file is a type-checking fixture; running it only proves the
    # stubs install and import. No etcd is implied at these addresses.
    try:
        value = asyncio.run(use_client(["http://127.0.0.1:2379"], b"typing/key", b"v"))
        assert isinstance(value, bytes)
        asyncio.run(follow_stream(["http://127.0.0.1:2379"], b"typing/key", 0))
    except EtcdError:
        pass


if __name__ == "__main__":
    main()
