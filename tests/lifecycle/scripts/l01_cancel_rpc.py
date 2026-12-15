"""L1: cancel an RPC in flight; the future must be dropped promptly."""

import asyncio

from etcd3_rpy import _native as n


async def main() -> None:
    hooks = n._test_hooks
    flag = hooks.DropFlag()
    try:
        await asyncio.wait_for(hooks.slow(5000, flag), timeout=0.05)
    except TimeoutError:
        pass
    else:
        raise AssertionError("the slow call must time out")
    # the Rust future must be dropped within 1 s of the cancellation
    await asyncio.sleep(1.0)
    assert flag.dropped, "the future was not dropped within 1s of cancellation"
    # the bridge keeps working after a cancellation
    async def one() -> int:
        return await hooks.noop(1)

    assert await one() == 1
    print("l01 ok")


asyncio.run(main())
