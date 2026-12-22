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

import contextlib  # noqa: E402
import shutil  # noqa: E402
import ssl  # noqa: E402
import subprocess  # noqa: E402
import sys  # noqa: E402
import time  # noqa: E402
import urllib.request  # noqa: E402
import uuid  # noqa: E402
from collections.abc import Callable, Iterator  # noqa: E402
from pathlib import Path  # noqa: E402
from typing import Any, TypeVar  # noqa: E402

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
    """The client URL of a (re)started container. The host port is read
    from the engine directly: testcontainers' own lookup has returned a
    sibling port's mapping under Python 3.14."""
    host = container.get_container_host_ip()
    mapped = container.get_wrapped_container().attrs["NetworkSettings"]["Ports"][f"{port}/tcp"]
    return f"{scheme}://{host}:{mapped[0]['HostPort']}"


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
def auth_etcd() -> Iterator[tuple[Any, str]]:
    """An etcd with auth enabled and the shared access store provisioned.

    A second plaintext listener serves as the second address the
    maintenance auth tests address."""
    container, url = start_etcd(extra_args=SIMPLE_TOKEN_TTL_ARGS, plain_listener=True)
    try:
        provision_access_store(Gateway(url))
        yield container, url
    finally:
        container.stop(force=True)


@pytest.fixture(scope="session")
def auth_etcd_url(auth_etcd: tuple[Any, str]) -> str:
    """The client URL of the auth-enabled etcd."""
    return auth_etcd[1]


@pytest.fixture(scope="session")
def auth_urls(auth_etcd: tuple[Any, str]) -> list[str]:
    """Both client addresses of the auth-enabled etcd."""
    container, url = auth_etcd
    return [url, container_url(container, port=ETCD_PROVISION_PORT)]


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
    last_error: AssertionError | None = None
    mtls_args = (f"--cert-file={tls_pki.container(tls_pki.server)}",
                 f"--key-file={tls_pki.container(tls_pki.server_key)}",
                 f"--trusted-ca-file={tls_pki.container(tls_pki.ca)}",
                 "--client-cert-auth",
                 *SIMPLE_TOKEN_TTL_ARGS)
    container: Any | None = None
    url = ""
    try:
        # Docker Desktop's port machinery occasionally wires a fresh
        # container's forwards to stale listeners under the churn of a
        # long run: the plain-listener request lands on the mTLS listener
        # and the gateway's internal dial answers "tls: bad certificate".
        # A restart keeps the confused forwards, so the fallback tears the
        # container down and starts a fresh one on fresh ports; a genuine
        # setup error still raises on the second pass.
        for attempt in range(3):
            if container is not None:
                container.stop(force=True)
                container = None
                # Let the stale forwards of the confused container expire
                # before a fresh one takes fresh ports.
                time.sleep(3)
            container, url = start_etcd(
                extra_args=mtls_args,
                volumes=tls_pki.mount(),
                scheme="https",
                plain_listener=True,
            )
            gateway = Gateway(container_url(container, port=ETCD_PROVISION_PORT))
            try:
                provision_access_store(gateway, passwordless=("alice",))
                break
            except AssertionError as setup_error:
                last_error = setup_error
        else:
            raise last_error or RuntimeError("the mTLS etcd never provisioned")
        yield url
    finally:
        if container is not None:
            container.stop(force=True)


# --- Cluster environment (step 8) ---

def _resolve_cluster_host() -> str:
    """The name that reaches the engine's published ports both from this
    process and from the etcd members. Under Docker Desktop (macOS, the
    dev container) `host.docker.internal` resolves; on a native Linux
    engine (GitHub runners) the members live on the default bridge and
    share the bridge gateway with the host."""
    import socket

    try:
        socket.getaddrinfo("host.docker.internal", None)
    except socket.gaierror:
        pass
    else:
        return "host.docker.internal"
    import docker

    try:
        network = docker.from_env().networks.get("bridge")
        return str(network.attrs["IPAM"]["Config"][0]["Gateway"])
    except Exception:  # noqa: BLE001 - a non-standard engine setup
        return "127.0.0.1"


CLUSTER_HOST = _resolve_cluster_host()

# The address a test process uses to reach a container's published port:
# the same name as CLUSTER_HOST under Docker Desktop (macOS, the dev
# container); on a native Linux engine the ports are published on the
# runner itself.
HOST_ADDRESS = "127.0.0.1" if CLUSTER_HOST != "host.docker.internal" else CLUSTER_HOST

T = TypeVar("T")


_USED_PORTS: set[int] = set()


def free_port() -> int:
    """A port free in the dev container that this process has never
    published before. The dev container's view of "free" says nothing
    about the host docker-proxy: a port of a just-removed container stays
    "already allocated" for a while, so a fresh port is safer than a
    reused one; a host-side conflict is still retried by the callers."""
    import socket

    while True:
        with socket.socket() as sock:
            sock.bind(("0.0.0.0", 0))
            port = sock.getsockname()[1]
        if port not in _USED_PORTS:
            _USED_PORTS.add(port)
            return port


def _container_target() -> Path:
    """The workspace `target/` directory as this container sees it: files
    created here appear on the host through the bind mount."""
    return Path(__file__).resolve().parents[2] / "target"


def workspace_host_target() -> Path:
    """The host path of the workspace `target/` directory: the source a
    volume mount must name for the host engine. Inside the dev container
    the local path is a bind mount and translates through the engine;
    on a host (GitHub runners, native Linux) the local path is already
    the host path."""
    name = os.environ.get("HOSTNAME")
    if name:
        with contextlib.suppress(Exception):
            import docker

            me = docker.from_env().containers.get(name)
            host_workspace = next(
                (m["Source"] for m in me.attrs["Mounts"] if m["Destination"] == "/workspaces"), None
            )
            if host_workspace:
                return Path(host_workspace) / "target"
    return _container_target()


def host_path(path: Path) -> Path:
    """The host path of a file this process created under `target/`: the
    source a volume mount must name for the host engine. Inside the dev
    container the local path translates through the engine; on a host
    (GitHub runners, native Linux) it is returned as is."""
    host_target = workspace_host_target()
    local_target = _container_target()
    try:
        return host_target / path.relative_to(local_target)
    except ValueError:  # the file is not under target/
        return path


class Node:
    """One etcd member of a test cluster: a docker-managed container with
    fixed published host ports, addressed as `host.docker.internal`."""

    def __init__(
        self,
        container: Any,
        name: str,
        peer_port: int,
        client_port: int,
        data_dir: Path | None = None,
    ) -> None:
        self.container = container
        self.name = name
        self.peer_port = peer_port
        self.client_port = client_port
        self.data_dir = data_dir
        self.peer_url = f"http://{CLUSTER_HOST}:{peer_port}"
        self.url = f"http://{CLUSTER_HOST}:{client_port}"

    def wait_healthy(self, timeout: float = 30.0) -> None:
        deadline = time.monotonic() + timeout
        while time.monotonic() < deadline:
            try:
                with urllib.request.urlopen(f"{self.url}/health", timeout=2) as response:
                    if b"true" in response.read():
                        return
            except Exception:  # noqa: BLE001 - any failure means "not yet"
                time.sleep(0.2)
        logs = self.container.logs().decode(errors="replace")[-3000:]
        raise RuntimeError(f"etcd {self.name} did not become healthy:\n{logs}")

    def stop(self) -> None:
        self.container.stop(timeout=5)

    def remove(self) -> None:
        try:
            self.container.remove(force=True)
        except Exception:  # noqa: BLE001 - already gone
            pass


class Cluster:
    """The etcd members this suite manages as containers.

    The tests drive the membership through the library; the etcd processes
    are started, stopped and restarted through this class. A member added
    with `member_add` gets its process with `add`; a stopped member returns
    with `restart`, from the same data directory — a fresh directory makes
    etcd panic while the cluster expects its log.
    """

    def __init__(self, cluster_id: str, nodes: dict[str, Node], data: bool = False) -> None:
        self.cluster_id = cluster_id
        self.nodes = nodes
        # Only a data cluster mounts a directory per member: a member that
        # rejoins or restarts needs its log, and the directories of one
        # cluster are never another cluster's to delete.
        self.data = data

    @property
    def urls(self) -> list[str]:
        return [self.nodes[name].url for name in sorted(self.nodes)]

    def member_list(self) -> list[dict]:
        """The cluster members as the JSON gateway reports them, through
        the first member that answers."""
        last_error: Exception | None = None
        for node in self.nodes.values():
            try:
                ok, payload = Gateway(node.url).call("cluster/member/list")
                if ok:
                    return payload["members"]
                last_error = RuntimeError(f"the gateway refused: {payload}")
            except Exception as error:  # noqa: BLE001 - try the next member
                last_error = error
        raise last_error or RuntimeError("no member answered the gateway")

    def _cluster_argument(self) -> str:
        """`name=url` for every started member, `<hex id>=url` for the
        registered-but-unstarted ones — the etcdctl-style bootstrap list."""
        return ",".join(
            f"{member.get('name') or member['ID']}={member['peerURLs'][0]}"
            for member in self.member_list()
        )

    def _start_member(
        self,
        name: str,
        peer_port: int,
        client_port: int,
        state: str,
        cluster_argument: str,
        extra_args: tuple[str, ...] = (),
    ) -> Node:
        import docker

        data_dir: Path | None = None
        volumes = {}
        if self.data:
            data_dir = _container_target() / "cluster-data" / f"{self.cluster_id}-{name}"
            data_dir.mkdir(parents=True, exist_ok=True)
            volumes[str(workspace_host_target() / "cluster-data" / f"{self.cluster_id}-{name}")] = {
                "bind": "/etcd-data",
                "mode": "rw",
            }
        command = (
            "etcd "
            f"--name {name} "
            "--listen-client-urls http://0.0.0.0:2379 "
            f"--advertise-client-urls http://{CLUSTER_HOST}:{client_port} "
            "--listen-peer-urls http://0.0.0.0:2380 "
            f"--initial-advertise-peer-urls http://{CLUSTER_HOST}:{peer_port} "
            f"--initial-cluster {cluster_argument} "
            f"--initial-cluster-state {state}"
        )
        if data_dir is not None:
            command += " --data-dir /etcd-data"
        if extra_args:
            command += " " + " ".join(extra_args)
        container = docker.from_env().containers.run(
            ETCD_IMAGE,
            name=f"etcd3rpy-{self.cluster_id or 'single'}-{name}",
            command=command,
            detach=True,
            auto_remove=False,
            ports={"2379/tcp": ("0.0.0.0", client_port), "2380/tcp": ("0.0.0.0", peer_port)},
            volumes=volumes,
        )
        return Node(container, name, peer_port, client_port, data_dir)

    def add(self, name: str, peer_url: str, extra_args: tuple[str, ...] = ()) -> Node:
        """Start the process of a member already registered with
        `member_add(peer_url)`: etcd derives the member identity from the
        peer URLs, so the process must advertise the registered one, and
        etcd finds itself in `--initial-cluster` by name — the registered
        member has no name yet, so this one takes its own."""
        members = self.member_list()
        entries = []
        for member in members:
            peer = member["peerURLs"][0]
            label = member.get("name") or member["ID"]
            if peer == peer_url:
                label = name
            entries.append(f"{label}={peer}")
        peer_port = int(peer_url.rsplit(":", 1)[1])
        last_error: Exception | None = None
        for _attempt in range(3):
            try:
                node = self._start_member(
                    name, peer_port, free_port(), "existing", ",".join(entries), extra_args
                )
            except Exception as error:  # noqa: BLE001 - a taken host port is retried
                if "already allocated" not in str(error) and "address already in use" not in str(error):
                    raise
                last_error = error
                continue
            try:
                node.wait_healthy()
            except Exception:
                node.remove()  # not registered yet: close() would miss it
                raise
            self.nodes[name] = node
            return node
        raise last_error or RuntimeError(f"the member {name} never started")

    def restart(self, name: str, peer_port: int | None = None, extra_args: tuple[str, ...] = ()) -> Node:
        """Return a stopped member with its own data directory, optionally
        on a new peer port (after `member_update`); without one it comes
        back on the registered peer URL."""
        old = self.nodes[name]
        if old.container.status == "running":
            old.stop()
        old.remove()
        last_error: Exception | None = None
        for _attempt in range(3):
            try:
                node = self._start_member(
                    name,
                    peer_port if peer_port is not None else old.peer_port,
                    free_port(),
                    "existing",
                    self._cluster_argument(),
                    extra_args,
                )
            except Exception as error:  # noqa: BLE001 - a taken host port is retried
                if "already allocated" not in str(error) and "address already in use" not in str(error):
                    raise
                last_error = error
                continue
            try:
                node.wait_healthy()
            except Exception:
                node.remove()  # not registered yet: close() would miss it
                raise
            self.nodes[name] = node
            return node
        raise last_error or RuntimeError(f"the member {name} never restarted")

    def stop(self, name: str) -> None:
        self.nodes[name].stop()

    def remove(self, name: str) -> None:
        """Remove the container of a stopped member (after `member_remove`)."""
        self.nodes[name].remove()
        del self.nodes[name]

    def close(self) -> None:
        for node in self.nodes.values():
            if node.container.status == "running":
                node.stop()
            node.remove()
        if self.data:
            # Only this cluster's own directories: another cluster's
            # member may have its database under the same tree, and
            # removing it kills the running etcd (the purge loop hits the
            # disappeared snap directory and exits fatally).
            for child in (_container_target() / "cluster-data").glob(f"{self.cluster_id}-*"):
                shutil.rmtree(child, ignore_errors=True)
            parent = _container_target() / "cluster-data"
            with contextlib.suppress(OSError):
                parent.rmdir()


def start_etcd_cluster(
    names: tuple[str, ...], extra_args: tuple[str, ...] = (), data: bool = False
) -> Cluster:
    """Start a cluster of `names` and wait until every member answers.

    The peer URLs must be known before the containers start, so host ports
    are picked up front and published; when the host has no such port free,
    the whole start is retried with a fresh set, up to three attempts.
    """
    last_error: Exception | None = None
    for _attempt in range(3):
        cluster_id = uuid.uuid4().hex[:6]
        ports = {name: (free_port(), free_port()) for name in names}
        bootstrap = ",".join(
            f"{name}=http://{CLUSTER_HOST}:{ports[name][0]}" for name in names
        )
        started: list[Any] = []
        cluster = Cluster(cluster_id, {}, data=data)
        try:
            for name in names:
                peer_port, client_port = ports[name]
                started.append(
                    cluster._start_member(name, peer_port, client_port, "new", bootstrap, extra_args)
                )
            for node in started:
                node.wait_healthy()
            cluster.nodes = {node.name: node for node in started}
            return cluster
        except Exception as error:  # noqa: BLE001 - a taken host port is retried
            for container in started:
                try:
                    container.remove(force=True)
                except Exception:  # noqa: BLE001 - best effort
                    pass
            if not any(
                mark in str(error) for mark in ("address already in use", "port is already allocated")
            ):
                raise
            last_error = error
    raise RuntimeError("no free host ports for the cluster after three attempts") from last_error


async def retry_unhealthy(call: Callable[[], T], timeout: float = 10.0) -> T:
    """Repeat a cluster-change call while etcd refuses it with
    "etcdserver: unhealthy cluster": after a start, a membership or a
    leader change the leader needs five seconds of quorum health before
    it accepts another change. The callable may be sync or async."""
    import inspect

    from etcd3_rpy import EtcdUnavailable

    deadline = time.monotonic() + timeout
    delay = 0.25
    while True:
        try:
            result = call()
            if inspect.isawaitable(result):
                result = await result
            return result
        except EtcdUnavailable as error:
            if "unhealthy cluster" not in str(error) or time.monotonic() >= deadline:
                raise
            time.sleep(delay)
            delay = min(delay * 2, 1.0)


@pytest.fixture(scope="session")
def cluster_urls() -> Iterator[list[str]]:
    """A three-member cluster; the client URLs of its members."""
    cluster = start_etcd_cluster(("c0", "c1", "c2"))
    try:
        yield cluster.urls
    finally:
        cluster.close()


@pytest.fixture
def own_cluster() -> Iterator[Cluster]:
    """A private three-member cluster with persistent data directories a
    test may stop, restart, extend or shrink; the data is removed at the
    end."""
    cluster = start_etcd_cluster(("o0", "o1", "o2"), data=True)
    try:
        yield cluster
    finally:
        cluster.close()


@pytest.fixture(scope="session")
def quota_etcd_url() -> Iterator[str]:
    """A single etcd with a 32 MiB backend quota, for alarm scenarios."""
    container, url = start_etcd(extra_args=("--quota-backend-bytes=33554432",))
    try:
        yield url
    finally:
        container.stop(force=True)

