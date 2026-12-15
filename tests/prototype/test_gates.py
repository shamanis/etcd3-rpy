"""Lifecycle gates that need no etcd: each scenario is its own process.

Outcome classes per the prototype design:
- passed: exit code 0 and empty stderr;
- cosmetic: correct exit and result, but noise on stderr;
- blocker: hang (timeout), crash, or wrong result.
"""

import subprocess


def assert_passed(result: subprocess.CompletedProcess[str]) -> None:
    assert result.returncode == 0, f"stdout:\n{result.stdout}\nstderr:\n{result.stderr}"
    assert result.stderr.strip() == "", f"unexpected stderr:\n{result.stderr}"


def test_l01_cancel_rpc(run_gate) -> None:
    assert_passed(run_gate("l01_cancel_rpc.py"))


def test_l04a_loop_closed(run_gate) -> None:
    result = run_gate("l04a_loop_closed.py")
    assert result.returncode == 0, f"stdout:\n{result.stdout}\nstderr:\n{result.stderr}"
    if result.stderr.strip():
        # correct exit but delivery noise: cosmetic, recorded for the report
        print(f"[cosmetic] l4a stderr:\n{result.stderr}")
    else:
        print("[passed] l4a: no delivery noise on the closed loop")


def test_l04b_process_exit(run_gate) -> None:
    assert_passed(run_gate("l04b_process_exit.py"))


def test_l06_two_runs(run_gate) -> None:
    assert_passed(run_gate("l06_two_runs.py"))


def test_l07_two_threads(run_gate) -> None:
    assert_passed(run_gate("l07_two_threads.py"))


def test_l08_fork(run_gate) -> None:
    result = run_gate("l08_fork.py", timeout=60)
    assert result.returncode == 0, f"stdout:\n{result.stdout}\nstderr:\n{result.stderr}"
    print(f"[record] l8:\n{result.stdout.strip()}")


def test_l09_panic(run_gate) -> None:
    result = run_gate("l09_panic.py")
    # tokio prints the panic of the task to stderr before the crate turns it
    # into an exception: correct exit and result, so at worst cosmetic
    assert result.returncode == 0, f"stdout:\n{result.stdout}\nstderr:\n{result.stderr}"
    assert "raised" in result.stdout, result.stdout
    if result.stderr.strip():
        print(f"[cosmetic] l9 stderr:\n{result.stderr}")
    else:
        print("[passed] l9: panic surfaced without stderr noise")


def test_runtime_threads(run_gate) -> None:
    assert_passed(run_gate("runtime_threads.py"))


def test_l11_gil_released(run_gate) -> None:
    result = run_gate("l11_gil_released.py")
    assert_passed(result)
    print(f"[record] l11: {result.stdout.strip()}")
