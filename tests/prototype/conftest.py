"""Fixtures for the prototype checks: gate scripts and watch schemes."""

import os
import subprocess
import sys
from collections.abc import Callable
from pathlib import Path

import pytest

from tests.conftest import start_etcd

SCRIPTS = Path(__file__).parent / "scripts"


@pytest.fixture
def run_gate() -> Callable[..., subprocess.CompletedProcess[str]]:
    """Run a lifecycle-gate script in its own process with a timeout."""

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


@pytest.fixture(params=["w1", "w2"])
def scheme(request: pytest.FixtureRequest) -> str:
    """Watch delivery scheme: per event (w1) or per batch (w2)."""
    return request.param


@pytest.fixture
def client(etcd_url: str):
    """A connected client for prototype operations."""
    from etcd3_rpy import _native

    return _native.sync_connect([etcd_url])


@pytest.fixture
def own_etcd_url() -> str:
    """A private etcd instance a test may stop mid-stream."""
    container, url = start_etcd()
    with container:
        yield url
