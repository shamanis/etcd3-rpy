"""The slow path of the watch `__anext__`.

`AsyncWatchStream.__anext__` serves buffered events natively; when the
buffer is empty it awaits this coroutine: wait for a wake-up on the
bridge, then pop. The pop happens after the awaiting coroutine actually
resumed, so a cancelled wait leaves every event in the buffer — the same
contract as `asyncio.Queue.get()`. One coroutine frame per batch of
events, not per event.
"""

from typing import Any

from etcd3_rpy._native import _lease_take as _lease_take  # type: ignore[attr-defined]  # added from Rust
from etcd3_rpy._native import _lease_wake as _lease_wake  # type: ignore[attr-defined]  # added from Rust
from etcd3_rpy._native import _watch_take as _take  # type: ignore[attr-defined]  # added from Rust
from etcd3_rpy._native import _watch_wake as _wake  # type: ignore[attr-defined]  # added from Rust


async def next_after(take: Any, wake: Any, stream: Any) -> Any:
    """Pop after the wake-up; shared by the watch and keep-alive streams.

    The pop happens after the awaiting coroutine actually resumed, so a
    cancelled wait leaves every item in the buffer — the same contract as
    `asyncio.Queue.get()`. One coroutine frame per batch of items, not per
    item. `take` and `wake` are the native pair of one stream kind.
    """
    while True:
        item = take(stream)
        if item is not None:
            return item
        await wake(stream)


async def next_after_wake(stream: Any) -> Any:
    return await next_after(_take, _wake, stream)
