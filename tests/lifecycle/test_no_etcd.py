"""Lifecycle scenarios that need no etcd (and the debug test hooks)."""

import pytest


def _hooks_absent() -> bool:
    from etcd3_rpy import _native

    return not hasattr(_native, "_test_hooks")


pytestmark = pytest.mark.skipif(
    _hooks_absent(), reason="release wheel: the test hooks are absent"
)


def test_l01_cancel_rpc(clean_run) -> None:
    clean_run("l01_cancel_rpc.py")


def test_l04a_loop_closed_during_call(clean_run) -> None:
    clean_run("l04a_loop_closed.py")


def test_l04b_process_exit_during_call(clean_run) -> None:
    clean_run("l04b_process_exit.py")


def test_l09a_panic_in_async_task(clean_run) -> None:
    clean_run("l09a_panic_async.py")


def test_l09b_panic_in_sync_call(clean_run) -> None:
    clean_run("l09b_panic_sync.py")


def test_l11_gil_released_during_sync_call(clean_run) -> None:
    clean_run("l11_gil_released.py")
