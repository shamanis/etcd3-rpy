"""Every python block of the README runs as a test, against a real etcd.

An outdated example must not survive unnoticed; each block is a separate
process so one failure cannot poison the next.
"""

import os
import re
import subprocess
import sys
from pathlib import Path

import pytest

pytestmark = pytest.mark.integration

README = Path(__file__).parents[2] / "README.md"

BLOCK = re.compile(r"```python\n(.*?)```", re.DOTALL)


def readme_blocks() -> list[str]:
    return BLOCK.findall(README.read_text())


@pytest.mark.parametrize("index", range(len(readme_blocks())))
def test_readme_block_runs(index: int) -> None:
    source = readme_blocks()[index]

    # A private etcd per block; the container logic is inlined because this
    # module must not import the integration package.
    os.environ.setdefault("TESTCONTAINERS_RYUK_DISABLED", "true")
    from testcontainers.core.container import DockerContainer
    from testcontainers.core.waiting_utils import wait_for_logs

    container = DockerContainer(image="gcr.io/etcd-development/etcd:v3.5.36")
    container.with_exposed_ports(2379)
    container.with_command(
        "etcd "
        "--listen-client-urls http://0.0.0.0:2379 "
        "--advertise-client-urls http://127.0.0.1:2379 "
        "--listen-peer-urls http://0.0.0.0:2380 "
        "--initial-advertise-peer-urls http://0.0.0.0:2380 "
        "--initial-cluster default=http://0.0.0.0:2380"
    )
    container.start()
    wait_for_logs(container, "ready to serve client requests", timeout=60)
    host = container.get_container_host_ip()
    port = container.get_exposed_port(2379)
    url = f"http://{host}:{port}"

    try:
        process = subprocess.run(
            [sys.executable, "-c", source.replace("http://127.0.0.1:2379", url)],
            capture_output=True,
            text=True,
            timeout=60,
            env=os.environ,
            check=False,
        )
    finally:
        import contextlib

        with contextlib.suppress(Exception):
            container.stop(force=True)

    assert process.returncode == 0, (
        f"README block {index} failed\nstdout:\n{process.stdout}\n"
        f"stderr:\n{process.stderr}"
    )
    assert process.stderr.strip() == "", f"README block {index}: stderr noise"
