"""The slow path of the watch `__anext__`.

`AsyncWatchStream.__anext__` serves buffered events natively; when the
buffer is empty it awaits this coroutine: wait for a wake-up on the
bridge, then pop. The pop happens after the awaiting coroutine actually
resumed, so a cancelled wait leaves every event in the buffer — the same
contract as `asyncio.Queue.get()`. One coroutine frame per batch of
events, not per event.
"""

from typing import Any

from etcd3_rpy._native import _watch_take as _take  # type: ignore[attr-defined]  # added from Rust
from etcd3_rpy._native import _watch_wake as _wake  # type: ignore[attr-defined]  # added from Rust


async def next_after_wake(stream: Any) -> Any:
    while True:
        event = _take(stream)
        if event is not None:
            return event
        await _wake(stream)
