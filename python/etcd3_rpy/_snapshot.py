"""The slow path of the snapshot `__anext__`.

The native future answers `None` at the end of the snapshot, but Python
needs `StopAsyncIteration` raised inside the coroutine — a bridge future
can only carry the library's exceptions, so this frame turns the two
together. One frame per chunk.
"""

from typing import Any

from etcd3_rpy._native import _snapshot_next_chunk as _next_chunk  # type: ignore[attr-defined]  # added from Rust


async def next_chunk(stream: Any) -> bytes:
    """The next chunk of the snapshot; `StopAsyncIteration` at the end."""
    chunk = await _next_chunk(stream)
    if not isinstance(chunk, bytes):
        raise StopAsyncIteration
    return chunk
