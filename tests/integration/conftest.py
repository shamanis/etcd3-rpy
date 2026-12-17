"""Shared fixtures for integration tests: an etcd container per pytest run.

Testcontainers starts etcd on the host Docker engine (the socket is mounted
into the dev container), so no fixed ports are occupied and every run is
isolated.

The auth fixtures share one etcd through the JSON gateway: the fixtures
themselves must not depend on the library under test, so the access store
is provisioned over HTTP before any client connects.
"""

import os

# Ryuk, the testcontainers reaper, connects back to the test process over the
# network; that callback cannot be routed through the mounted socket in this
# container-in-container setup on Docker Desktop. Every container is cleaned
# up by its `with container:` block, so the reaper is not needed.
os.environ.setdefault("TESTCONTAINERS_RYUK_DISABLED", "true")

import shutil  # noqa: E402
import subprocess  # noqa: E402
import urllib.request  # noqa: E402
from collections.abc import Iterator  # noqa: E402
from pathlib import Path  # noqa: E402
from typing import Any  # noqa: E402

import pytest  # noqa: E402
from testcontainers.core.container import DockerContainer  # noqa: E402
from testcontainers.core.waiting_utils import wait_for_logs  # noqa: E402

from _etcd_auth import (  # noqa: E402
    JWT_TOKEN_TTL_ARGS,
    SIMPLE_TOKEN_TTL_ARGS,
    Gateway,
    jwt_keys,
    provision_access_store,
)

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

def start_etcd(
    extra_args: tuple[str, ...] = (), volumes: dict[str, dict[str, str]] | None = None
) -> tuple[Any, str]:
    """Start a private etcd container; return `(container, client_url)`.

    `extra_args` are appended to the server command (auth token settings);
    `volumes` maps host paths to `{"bind": ..., "mode": ...}` mounts (the
    JWT key files, which the etcd image cannot create itself — it has no
    shell). The caller owns the container and must stop it explicitly with
    `container.stop(force=True)` — `start()` has already been called here,
    so `with container:` would start a second container and orphan this
    one (that leak used to leave an etcd per pytest run on the host).
    """
    command = _ETCD_COMMAND
    if extra_args:
        command += " " + " ".join(extra_args)
    container = DockerContainer(image=ETCD_IMAGE)
    container.with_exposed_ports(ETCD_CLIENT_PORT)
    container.with_command(command)
    for host_path, mount in (volumes or {}).items():
        container.with_volume_mapping(host_path, mount["bind"], mode=mount.get("mode", "ro"))
    container.start()
    wait_for_logs(container, "ready to serve client requests", timeout=60)
    host = container.get_container_host_ip()
    port = container.get_exposed_port(ETCD_CLIENT_PORT)
    return container, f"http://{host}:{port}"


def container_url(container: Any) -> str:
    """The client URL of a (re)started container."""
    host = container.get_container_host_ip()
    port = container.get_exposed_port(ETCD_CLIENT_PORT)
    return f"http://{host}:{port}"


@pytest.fixture(scope="session")
def etcd_url() -> Iterator[str]:
    """Start an etcd container and yield the client URL on the host."""
    container, url = start_etcd()
    try:
        yield url
    finally:
        container.stop(force=True)


@pytest.fixture
def own_etcd_url() -> Iterator[tuple[Any, str]]:
    """A private etcd instance a test may stop or restart mid-run."""
    container, url = start_etcd()
    try:
        yield container, url
    finally:
        # The test may have already removed the container by force.
        import contextlib

        with contextlib.suppress(Exception):
            container.stop(force=True)


@pytest.fixture(scope="session")
def auth_etcd_url() -> Iterator[str]:
    """An etcd with auth enabled and the shared access store provisioned."""
    container, url = start_etcd(extra_args=SIMPLE_TOKEN_TTL_ARGS)
    try:
        provision_access_store(Gateway(url))
        yield url
    finally:
        container.stop(force=True)


@pytest.fixture(scope="session")
def auth_gateway(auth_etcd_url: str) -> Gateway:
    """The JSON gateway of the auth-enabled etcd, for out-of-band setup."""
    return Gateway(auth_etcd_url)


@pytest.fixture
def own_auth_etcd_url() -> Iterator[tuple[Any, str]]:
    """A private etcd with the short token TTL for enable/disable/restart."""
    container, url = start_etcd(extra_args=SIMPLE_TOKEN_TTL_ARGS)
    try:
        yield container, url
    finally:
        import contextlib

        with contextlib.suppress(Exception):
            container.stop(force=True)


@pytest.fixture(scope="session")
def jwt_gateway(jwt_etcd_url: str) -> Gateway:
    """The JSON gateway of the JWT-mode etcd, for out-of-band setup."""
    return Gateway(jwt_etcd_url)


@pytest.fixture(scope="session")
def jwt_etcd_url() -> Iterator[str]:
    """An etcd issuing short-lived JWT tokens, auth enabled and provisioned.

    Skipped when the host path of the key directory cannot be determined.
    """
    keys_dir, host_keys = jwt_keys()
    container, url = start_etcd(extra_args=JWT_TOKEN_TTL_ARGS, volumes={host_keys: {"bind": "/keys", "mode": "ro"}})
    try:
        provision_access_store(Gateway(url))
        yield url
    finally:
        container.stop(force=True)
        shutil.rmtree(keys_dir, ignore_errors=True)

