"""Lifecycle scenarios that need etcd: the URL comes in ETCD_URL."""

import os
from collections.abc import Iterator

import pytest

# The shared image constant from the tests directory: the package marker of
# `lifecycle/` puts that directory on sys.path under the default import mode.
from _etcd import ETCD_IMAGE

pytestmark = pytest.mark.integration


@pytest.fixture(scope="module")
def etcd_env() -> Iterator[dict[str, str]]:
    # A private etcd for the module; the container logic is inlined because
    # this module must not import the integration package (the light venvs
    # have no testcontainers).
    os.environ.setdefault("TESTCONTAINERS_RYUK_DISABLED", "true")
    from testcontainers.core.container import DockerContainer
    from testcontainers.core.waiting_utils import wait_for_logs

    container = DockerContainer(
        image=ETCD_IMAGE,
    )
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

    previous = os.environ.get("ETCD_URL")
    os.environ["ETCD_URL"] = url
    yield {"ETCD_URL": url}
    if previous is None:
        os.environ.pop("ETCD_URL", None)
    else:
        os.environ["ETCD_URL"] = previous
    import contextlib

    with contextlib.suppress(Exception):
        container.stop(force=True)


def test_l05_exit_with_live_watch(clean_run, etcd_env) -> None:
    clean_run("l05_exit_with_watch.py")


def test_l06_two_runs_one_client(clean_run, etcd_env) -> None:
    clean_run("l06_two_runs.py")


def test_l07_two_threads_two_loops(clean_run, etcd_env) -> None:
    clean_run("l07_two_threads.py")


def test_l08a_fork_async_child_fails_fast(clean_run, etcd_env) -> None:
    clean_run("l08a_fork_async.py")


def test_l08b_fork_sync_child_fails_fast(clean_run, etcd_env) -> None:
    clean_run("l08b_fork_sync.py")


def test_l08c_fresh_sync_client_works_in_the_child(clean_run, etcd_env) -> None:
    clean_run("l08c_fork_fresh_sync.py")


def test_l12_exit_with_blocked_sync_next(clean_run, etcd_env) -> None:
    clean_run("l12_sync_watch_exit.py")


def test_l13_exit_with_live_keep_alive(clean_run, etcd_env) -> None:
    clean_run("l13_exit_with_keep_alive.py")
