"""Lifecycle checks: each scenario is its own process with a timeout.

A hang becomes a red test instead of a stuck run. The expected outcome is
a zero exit code and a clean stderr; the panic scenarios whitelist the
one line tokio prints before converting the panic into an exception.
"""

import os
import subprocess
import sys
from collections.abc import Callable
from pathlib import Path

import pytest

SCRIPTS = Path(__file__).parent / "scripts"

# The standard Rust panic hook prints to stderr before the panic is caught
# and converted — in async tasks (tokio prints the task's panic) and in
# sync calls (std prints it) alike. The noise is not suppressable from our
# side; recorded in the prototype.
KNOWN_STDERR = {
    "l09a_panic_async.py",
    "l09b_panic_sync.py",
}


@pytest.fixture
def run_process() -> Callable[..., subprocess.CompletedProcess[str]]:
    def run(
        name: str,
        *,
        timeout: float = 30.0,
        env: dict[str, str] | None = None,
    ) -> subprocess.CompletedProcess[str]:
        full_env = os.environ | (env or {})
        return subprocess.run(
            [sys.executable, str(SCRIPTS / name)],
            capture_output=True,
            text=True,
            timeout=timeout,
            env=full_env,
            check=False,
        )

    return run


def assert_clean(result: subprocess.CompletedProcess[str], name: str) -> None:
    assert result.returncode == 0, (
        f"{name} exited with {result.returncode}\n"
        f"stdout:\n{result.stdout}\nstderr:\n{result.stderr}"
    )
    if name in KNOWN_STDERR:
        # The only tolerated noise: the panic message tokio prints.
        assert "panic" in result.stderr, f"{name}: unexpected stderr:\n{result.stderr}"
    else:
        assert result.stderr.strip() == "", f"{name}: stderr:\n{result.stderr}"


@pytest.fixture
def clean_run(run_process: Callable[..., subprocess.CompletedProcess[str]]):
    def run(name: str, **kwargs) -> subprocess.CompletedProcess[str]:
        result = run_process(name, **kwargs)
        assert_clean(result, name)
        return result

    return run
