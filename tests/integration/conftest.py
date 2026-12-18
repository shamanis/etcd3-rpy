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
import ssl  # noqa: E402
import subprocess  # noqa: E402
import sys  # noqa: E402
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

# The tests directory is not a package; `_pki` lives one level above.
sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
from _pki import Pki, make_pki  # noqa: E402

# Pinned etcd: supported version per the project spec (3.5 line, latest patch).
# The official image lives on gcr.io; the ghcr.io mirror does not serve 3.5.x.
ETCD_IMAGE = "gcr.io/etcd-development/etcd:v3.5.36"
ETCD_CLIENT_PORT = 2379
# A second, plaintext listener the mTLS fixture provisions through: etcd's
# own JSON gateway dials the TLS listener without a client certificate and
# answers "tls: bad certificate" there (verified against 3.5.36), so the
# mTLS listener cannot provision itself.
ETCD_PROVISION_PORT = 2381
_ETCD_COMMAND = (
    "etcd "
    "--listen-client-urls {scheme}://0.0.0.0:2379{extra} "
    "--advertise-client-urls {scheme}://127.0.0.1:2379{extra} "
    "--listen-peer-urls http://0.0.0.0:2380 "
    "--initial-advertise-peer-urls http://0.0.0.0:2380 "
    "--initial-cluster default=http://0.0.0.0:2380"
)

def start_etcd(
    extra_args: tuple[str, ...] = (),
    volumes: dict[str, dict[str, str]] | None = None,
    scheme: str = "http",
    plain_listener: bool = False,
) -> tuple[Any, str]:
    """Start a private etcd container; return `(container, client_url)`.

    `extra_args` are appended to the server command (auth token settings,
    TLS certificate files); `volumes` maps host paths to
    `{"bind": ..., "mode": ...}` mounts (the JWT key files or the test PKI,
    which the etcd image cannot create itself — it has no shell);
    `scheme` picks the client listener protocol (`https` serves TLS);
    `plain_listener` adds a second plaintext listener on
    ETCD_PROVISION_PORT (reachable via `container_url(container, port=...)`)
    for provisioning an mTLS instance over the JSON gateway.
    The caller owns the container and must stop it explicitly with
    `container.stop(force=True)` — `start()` has already been called here,
    so `with container:` would start a second container and orphan this
    one (that leak used to leave an etcd per pytest run on the host).
    """
    extra = f",http://0.0.0.0:{ETCD_PROVISION_PORT}" if plain_listener else ""
    command = _ETCD_COMMAND.format(scheme=scheme, extra=extra)
    if extra_args:
        command += " " + " ".join(extra_args)
    container = DockerContainer(image=ETCD_IMAGE)
    container.with_exposed_ports(ETCD_CLIENT_PORT)
    if plain_listener:
        container.with_exposed_ports(ETCD_PROVISION_PORT)
    container.with_command(command)
    for host_path, mount in (volumes or {}).items():
        container.with_volume_mapping(host_path, mount["bind"], mode=mount.get("mode", "ro"))
    container.start()
    wait_for_logs(container, "ready to serve client requests", timeout=60)
    host = container.get_container_host_ip()
    port = container.get_exposed_port(ETCD_CLIENT_PORT)
    return container, f"{scheme}://{host}:{port}"


def container_url(container: Any, scheme: str = "http", port: int = ETCD_CLIENT_PORT) -> str:
    """The client URL of a (re)started container."""
    host = container.get_container_host_ip()
    return f"{scheme}://{host}:{container.get_exposed_port(port)}"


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


def _gateway_ssl_context(pki: Pki) -> ssl.SSLContext:
    """An `ssl` context trusting the test CA, for the TLS gateway."""
    return ssl.create_default_context(cafile=str(pki.ca))


@pytest.fixture(scope="session")
def tls_pki() -> Iterator[Pki]:
    """The shared test PKI; the directory is removed at session end."""
    pki = make_pki()
    try:
        yield pki
    finally:
        shutil.rmtree(pki.dir, ignore_errors=True)


@pytest.fixture(scope="session")
def tls_etcd_url(tls_pki: Pki) -> Iterator[str]:
    """An etcd serving TLS, authentication off."""
    container, url = start_etcd(
        extra_args=_tls_server_args(tls_pki, tls_pki.server),
        volumes=tls_pki.mount(),
        scheme="https",
    )
    try:
        yield url
    finally:
        container.stop(force=True)


@pytest.fixture
def own_tls_etcd_url(tls_pki: Pki) -> Iterator[tuple[Any, str]]:
    """A private TLS etcd a test may stop mid-run."""
    container, url = start_etcd(
        extra_args=_tls_server_args(tls_pki, tls_pki.server),
        volumes=tls_pki.mount(),
        scheme="https",
    )
    try:
        yield container, url
    finally:
        import contextlib

        with contextlib.suppress(Exception):
            container.stop(force=True)


@pytest.fixture
def expired_tls_etcd_url(tls_pki: Pki) -> Iterator[str]:
    """A private TLS etcd whose server certificate expired in 2025."""
    container, url = start_etcd(
        extra_args=_tls_server_args(tls_pki, tls_pki.server_expired),
        volumes=tls_pki.mount(),
        scheme="https",
    )
    try:
        yield url
    finally:
        container.stop(force=True)


def _tls_server_args(pki: Pki, certificate: Path) -> tuple[str, ...]:
    """The server-side TLS flags pointing into the mounted PKI."""
    return (
        f"--cert-file={pki.container(certificate)}",
        f"--key-file={pki.container(pki.server_key)}",
    )


@pytest.fixture(scope="session")
def tls_auth_etcd_url(tls_pki: Pki) -> Iterator[str]:
    """An etcd serving TLS with auth enabled; client certificates are not
    checked, so the identity is the token's."""
    container, url = start_etcd(
        extra_args=(f"--cert-file={tls_pki.container(tls_pki.server)}",
                    f"--key-file={tls_pki.container(tls_pki.server_key)}",
                    *SIMPLE_TOKEN_TTL_ARGS),
        volumes=tls_pki.mount(),
        scheme="https",
    )
    try:
        provision_access_store(Gateway(url, ssl_context=_gateway_ssl_context(tls_pki)))
        yield url
    finally:
        container.stop(force=True)


@pytest.fixture(scope="session")
def mtls_etcd_url(tls_pki: Pki) -> Iterator[str]:
    """An etcd serving TLS that requires client certificates, with auth
    enabled; `alice` is a certificate-only user.

    Provisioning goes through the JSON gateway on the extra plaintext
    listener: over the mTLS listener the gateway's internal gRPC dial has
    no client certificate to present and etcd answers "tls: bad
    certificate" (verified against 3.5.36).
    """
    container, url = start_etcd(
        extra_args=(f"--cert-file={tls_pki.container(tls_pki.server)}",
                    f"--key-file={tls_pki.container(tls_pki.server_key)}",
                    f"--trusted-ca-file={tls_pki.container(tls_pki.ca)}",
                    "--client-cert-auth",
                    *SIMPLE_TOKEN_TTL_ARGS),
        volumes=tls_pki.mount(),
        scheme="https",
        plain_listener=True,
    )
    try:
        provision_url = container_url(container, port=ETCD_PROVISION_PORT)
        gateway = Gateway(provision_url)
        provision_access_store(gateway, passwordless=("alice",))
        yield url
    finally:
        container.stop(force=True)

