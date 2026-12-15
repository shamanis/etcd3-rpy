"""Shared fixtures for tests that need etcd: one container per pytest run.

Testcontainers starts etcd on the host Docker engine (the socket is mounted
into the dev container), so no fixed ports are occupied and every run is
isolated.
"""

import os

# Ryuk, the testcontainers reaper, connects back to the test process over the
# network; that callback cannot be routed through the mounted socket in this
# container-in-container setup on Docker Desktop. Every container is cleaned
# up by its `with container:` block, so the reaper is not needed.
os.environ.setdefault("TESTCONTAINERS_RYUK_DISABLED", "true")

import pytest  # noqa: E402

# Pinned etcd: supported version per the project spec (3.5 line, latest patch).
# The official image lives on gcr.io; the ghcr.io mirror does not serve 3.5.x.
ETCD_IMAGE = "gcr.io/etcd-development/etcd:v3.5.36"
ETCD_CLIENT_PORT = 2379
_ETCD_COMMAND = (
    "etcd "
    "--listen-client-urls http://0.0.0.0:2379 "
    "--advertise-client-urls http://127.0.0.1:2379 "
    "--listen-peer-urls http://0.0.0.0:2380 "
    "--initial-advertise-peer-urls http://0.0.0.0:2380 "
    "--initial-cluster default=http://0.0.0.0:2380"
)


def start_etcd() -> tuple[object, str]:
    """Start an etcd container; return (container, client URL).

    testcontainers is imported lazily so that collecting the test tree in
    a venv without it (the light matrix runs) still works; every caller
    that actually starts a container needs the package installed.
    """
    from testcontainers.core.container import DockerContainer
    from testcontainers.core.waiting_utils import wait_for_logs

    container = DockerContainer(image=ETCD_IMAGE)
    container.with_exposed_ports(ETCD_CLIENT_PORT)
    container.with_command(_ETCD_COMMAND)
    container.start()
    wait_for_logs(container, "ready to serve client requests", timeout=60)
    host = container.get_container_host_ip()
    port = container.get_exposed_port(ETCD_CLIENT_PORT)
    return container, f"http://{host}:{port}"


@pytest.fixture(scope="session")
def etcd_url() -> str:
    """Start an etcd container and yield the client URL on the host."""
    container, url = start_etcd()
    with container:
        yield url
