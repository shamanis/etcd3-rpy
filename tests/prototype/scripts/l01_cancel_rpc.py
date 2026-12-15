"""Gate L1: cancel an RPC in flight; the future must be dropped promptly."""

import os

if os.environ.get("PROTOTYPE_EVENT_LOOP") == "uvloop":
    import uvloop

    uvloop.install()  # noqa: F401 - switches the default event loop policy

import asyncio

from etcd3_rpy import _native as n


async def main() -> None:
    flag = n.DropFlag()
    try:
        await asyncio.wait_for(n.par_slow(5000, flag), timeout=0.05)
    except TimeoutError:
        pass
    else:
        raise AssertionError("the slow call must time out")
    # the Rust future must be dropped within 1 s of the cancellation
    await asyncio.sleep(1.0)
    assert flag.dropped, "the future was not dropped within 1s of cancellation"
    # the bridge keeps working after a cancellation
    assert await n.par_noop(1) == 1
    print("l1: ok - dropped flag set, next call works")


asyncio.run(main())
