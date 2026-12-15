"""Gate L8: fork after the first bridge call.

The child process carries a watchdog alarm so the parent never hangs: any
outcome (ok, fast failure, or the alarm firing) is recorded by the exit
code; only a parent-level hang would be a test failure.
"""

import asyncio
import os
import signal
import sys

from etcd3_rpy import _native as n


async def one() -> int:
    return await n.par_noop(1)


asyncio.run(one())  # the runtime exists before the fork

pid = os.fork()
if pid == 0:  # child
    signal.alarm(10)
    try:
        result = asyncio.run(one())
    except BaseException as exc:  # noqa: BLE001 - any failure is recorded
        print(f"l8-child: failed {type(exc).__name__}: {exc}")
        os._exit(1)
    print(f"l8-child: ok result={result}")
    os._exit(0)

_, status = os.waitpid(pid, 0)
code = os.waitstatus_to_exitcode(status)
print(f"l8-parent: child exit code {code}")
sys.exit(0)
