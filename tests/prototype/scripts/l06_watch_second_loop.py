"""Gate L6 with watch: one client and one stream across two asyncio.run
cycles; the second cycle must keep receiving events."""

import asyncio
import os

from etcd3_rpy import _native as n

KEY = f"proto-l6-watch/{os.getpid()}".encode()
STATE: dict[str, object] = {}


async def main(stage: int) -> None:
    client = STATE.get("client")
    if client is None:
        client = await n.par_connect([os.environ["ETCD_URL"]])
        STATE["client"] = client
    if stage == 0:
        stream = await n.par_watch(client, KEY, os.environ["WATCH_SCHEME"])
        STATE["stream"] = stream
        await n.par_put(client, KEY, b"a")
        event = await asyncio.wait_for(stream.__anext__(), 5)
        assert event.value == b"a"
    else:
        await n.par_put(client, KEY, b"b")
        stream = STATE["stream"]
        event = await asyncio.wait_for(stream.__anext__(), 5)  # type: ignore[attr-defined]
        assert event.value == b"b"
        await stream.aclose()  # type: ignore[attr-defined]


asyncio.run(main(0))
asyncio.run(main(1))
print("l6-watch: same client and stream across two asyncio.run cycles")
