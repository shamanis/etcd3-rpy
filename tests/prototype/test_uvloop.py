"""One-off experiment: the same lifecycle gates under uvloop.

The gate scripts switch to uvloop when PROTOTYPE_EVENT_LOOP=uvloop; the
outcomes must be identical to the GIL-build default loop runs.
"""

import importlib.util

import pytest

UVLOOP_ENV = {"PROTOTYPE_EVENT_LOOP": "uvloop"}

pytestmark = pytest.mark.skipif(
    importlib.util.find_spec("uvloop") is None,
    reason="no uvloop wheel for this interpreter",
)


def test_l1_cancel_rpc_under_uvloop(run_gate) -> None:
    result = run_gate("l01_cancel_rpc.py", env=UVLOOP_ENV)
    assert result.returncode == 0, result.stderr
    assert result.stderr.strip() == "", result.stderr


def test_l4_loop_closed_under_uvloop(run_gate) -> None:
    result = run_gate("l04a_loop_closed.py", env=UVLOOP_ENV)
    assert result.returncode == 0, result.stderr
    if result.stderr.strip():
        print(f"[cosmetic] l4a uvloop stderr:\n{result.stderr}")


def test_l4_process_exit_under_uvloop(run_gate) -> None:
    result = run_gate("l04b_process_exit.py", env=UVLOOP_ENV)
    assert result.returncode == 0, result.stderr


def test_l6_two_runs_under_uvloop(run_gate) -> None:
    result = run_gate("l06_two_runs.py", env=UVLOOP_ENV)
    assert result.returncode == 0, result.stderr
    assert result.stderr.strip() == "", result.stderr


def test_l7_two_threads_under_uvloop(run_gate) -> None:
    result = run_gate("l07_two_threads.py", env=UVLOOP_ENV)
    assert result.returncode == 0, result.stderr
    assert result.stderr.strip() == "", result.stderr


@pytest.mark.integration
def test_l5_exit_with_watch_under_uvloop(run_gate, scheme, etcd_url) -> None:
    result = run_gate(
        "l05_exit_with_watch.py",
        env=UVLOOP_ENV | {"WATCH_SCHEME": scheme, "ETCD_URL": etcd_url},
    )
    assert result.returncode == 0, result.stderr
    if result.stderr.strip():
        print(f"[cosmetic] l5 uvloop stderr:\n{result.stderr}")
