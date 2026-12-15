"""The `configure()` contract: tune the async runtime before the first
operation, and only then.

Needs the debug build: the first async operation is triggered through the
debug-only test hooks, so on a release wheel these tests skip. The runtime
is one per process, so the tune-up test runs first in this file and every
other file's tests tolerate an already-started runtime (invalid arguments
are rejected before the started check).
"""

import asyncio
import threading
from pathlib import Path

import pytest

import etcd3_rpy
from etcd3_rpy import EtcdInvalidArgument, EtcdRuntimeError


def _native():
    from etcd3_rpy import _native

    return _native


def _hooks():
    native = _native()
    if not hasattr(native, "_test_hooks"):
        pytest.skip("release wheel: the test hooks are absent")
    return native._test_hooks


def _thread_names() -> set[str]:
    # Threads come and go: an entry can vanish between the glob and the
    # read, that is not an error.
    names: set[str] = set()
    for path in Path("/proc/self/task").glob("*/comm"):
        try:
            names.add(path.read_text().strip())
        except FileNotFoundError:
            continue
    return names


def test_configure_tunes_the_runtime_before_the_first_operation() -> None:
    hooks = _hooks()
    etcd3_rpy.configure(worker_threads=2, max_blocking_threads=4)

    # No runtime threads exist before the first operation.
    assert not any(
        name.startswith("etcd3-rpy-") for name in _thread_names()
    ), "no runtime threads must exist before the first operation"

    async def one() -> int:
        return await hooks.noop(1)

    assert asyncio.run(one()) == 1
    names = _thread_names()
    assert "etcd3-rpy-async" in names, names

    # A busy GIL parks one delivery thread per in-flight call: the ceiling
    # must hold the queue instead of growing threads (2 workers + 4 pool).
    stop = threading.Event()

    def spinner() -> None:
        while not stop.is_set():
            pass

    spin = threading.Thread(target=spinner)
    spin.start()

    async def hundred_calls() -> None:
        flag = hooks.DropFlag()

        async def call() -> None:
            await hooks.slow(2000, flag)

        await asyncio.gather(*(call() for _ in range(100)))

    try:
        asyncio.run(hundred_calls())
    finally:
        stop.set()
        spin.join(5)
    assert not spin.is_alive(), "the spinner thread did not finish"

    busy = sum(1 for name in _thread_names() if name == "etcd3-rpy-async")
    assert busy <= 2 + 4, f"threads exceeded the configured ceiling: {busy}"

    # The runtime exists now; a second tune-up is a hard error, the
    # `torch.set_num_interop_threads` contract.
    with pytest.raises(EtcdRuntimeError):
        etcd3_rpy.configure(worker_threads=4)


def test_configure_rejects_non_positive_values() -> None:
    with pytest.raises(EtcdInvalidArgument):
        etcd3_rpy.configure(worker_threads=0)
    with pytest.raises(EtcdInvalidArgument):
        etcd3_rpy.configure(max_blocking_threads=-5)


def test_configure_rejects_non_integers() -> None:
    with pytest.raises(EtcdInvalidArgument):
        etcd3_rpy.configure(worker_threads="four")  # type: ignore[arg-type]
    with pytest.raises(EtcdInvalidArgument):
        etcd3_rpy.configure(max_blocking_threads=1.5)  # type: ignore[arg-type]
