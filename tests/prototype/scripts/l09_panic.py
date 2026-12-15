"""Gate L9: a panic inside the bridge task surfaces as an exception, and
the process stays alive."""

import asyncio

from etcd3_rpy import _native as n


async def main() -> None:
    try:
        await n.par_boom()
    except BaseException as exc:  # noqa: BLE001 - record the exact class
        print(f"l9: raised {type(exc).__module__}.{type(exc).__name__}: {exc}")
    else:
        raise AssertionError("the synthetic panic must raise")
    assert await n.par_noop(7) == 7
    print("l9: process alive, next call works")


asyncio.run(main())
