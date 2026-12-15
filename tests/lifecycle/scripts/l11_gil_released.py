"""L11: the GIL is released while a synchronous call blocks.

While one thread sits in a sync call, another thread must keep running
Python bytecode at no worse than half of its solo rate.
"""

import threading
import time

from etcd3_rpy import _native as n

hooks = n._test_hooks


def busy_loop_iterations(seconds: float) -> int:
    count = 0
    deadline = time.monotonic() + seconds
    while time.monotonic() < deadline:
        count += 1
    return count


baseline = busy_loop_iterations(1.0)

thread = threading.Thread(target=lambda: hooks.slow_sync(2000))
thread.start()
time.sleep(0.05)  # let the call enter the sync runtime
loaded = busy_loop_iterations(1.0)
thread.join(10)
assert not thread.is_alive(), "the sync call did not return"

ratio = loaded / baseline
assert ratio >= 0.5, (
    f"the GIL was not released: the busy loop kept {ratio:.0%} "
    f"({loaded} of {baseline} iterations)"
)
print(f"l11 ok - busy loop kept {ratio:.0%} of its solo rate")
