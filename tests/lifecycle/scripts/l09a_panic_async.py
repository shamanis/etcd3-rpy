"""L9 async: a panic inside a bridge task surfaces as an exception."""

import asyncio

from etcd3_rpy import RustPanic, _native as n


async def main() -> None:
    hooks = n._test_hooks
    try:
        await hooks.panic()
        raise AssertionError("the panic call must raise")
    except RustPanic:
        pass
    async def one() -> int:
        return await hooks.noop(1)

    assert await one() == 1
    print("l09a ok")


asyncio.run(main())
