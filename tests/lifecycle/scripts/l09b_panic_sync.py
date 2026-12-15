"""L9 sync: a panic inside a sync call surfaces as an exception."""

from etcd3_rpy import RustPanic, _native as n

hooks = n._test_hooks
try:
    hooks.panic_sync()
    raise AssertionError("the sync panic must raise")
except RustPanic:
    pass
# the bridge keeps working after a panic
assert hooks.slow_sync(50) is None
print("l09b ok")
