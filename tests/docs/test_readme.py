"""Every python block of the README runs as a test, against a real etcd.

An outdated example must not survive unnoticed; each block is a separate
process so one failure cannot poison the next.

A block whose code addresses `https://127.0.0.1:2379` runs against a TLS
etcd; a block that also passes `cert=` runs against one that checks
client certificates, with the PKI files of the test CA laid out in the
block's working directory (`ca.pem`, `client.pem` — CN `app`,
`client-key.pem`, `admin.pem` — CN `root`, `admin-key.pem`).
"""

import os
import re
import shutil
import subprocess
import sys
import tempfile
from pathlib import Path

import pytest

pytestmark = pytest.mark.integration

README = Path(__file__).parents[2] / "README.md"
TESTS = Path(__file__).parents[1]

BLOCK = re.compile(r"```python\n(.*?)```", re.DOTALL)


def readme_blocks() -> list[str]:
    return BLOCK.findall(README.read_text())


@pytest.mark.parametrize("index", range(len(readme_blocks())))
def test_readme_block_runs(index: int) -> None:
    source = readme_blocks()[index]
    needs_tls = "https://127.0.0.1:2379" in source
    # A word boundary keeps `ca_cert=` from counting as a client cert.
    needs_client_cert = needs_tls and re.search(r"\bcert=", source) is not None

    # A private etcd per block; the container logic is inlined because this
    # module must not import the integration package — but the PKI helper
    # of the tests directory is shared.
    os.environ.setdefault("TESTCONTAINERS_RYUK_DISABLED", "true")
    import sys as _sys

    if str(TESTS) not in _sys.path:
        _sys.path.insert(0, str(TESTS))
    from testcontainers.core.container import DockerContainer
    from testcontainers.core.waiting_utils import wait_for_logs

    from _etcd import ETCD_IMAGE
    from _pki import make_pki

    pki = make_pki() if needs_tls else None
    scheme = "https" if needs_tls else "http"
    command = (
        "etcd "
        "--listen-client-urls {scheme}://0.0.0.0:2379 "
        "--advertise-client-urls {scheme}://127.0.0.1:2379 "
        "--listen-peer-urls http://0.0.0.0:2380 "
        "--initial-advertise-peer-urls http://0.0.0.0:2380 "
        "--initial-cluster default=http://0.0.0.0:2380"
    )
    container = DockerContainer(image=ETCD_IMAGE)
    container.with_exposed_ports(2379)
    tls_flags = ""
    if needs_tls:
        tls_flags = (
            f" --cert-file={pki.container(pki.server)}"
            f" --key-file={pki.container(pki.server_key)}"
        )
        if needs_client_cert:
            tls_flags += (
                f" --trusted-ca-file={pki.container(pki.ca)} --client-cert-auth"
            )
        for host_path, mount in pki.mount().items():
            container.with_volume_mapping(host_path, mount["bind"], mode="ro")
    container.with_command(command.format(scheme=scheme) + tls_flags)
    try:
        container.start()
        wait_for_logs(container, "ready to serve client requests", timeout=60)
        host = container.get_container_host_ip()
        port = container.get_exposed_port(2379)
        url = f"{scheme}://{host}:{port}"

        workdir = None
        if needs_tls:
            # The block's working directory carries the files it names.
            workdir = Path(tempfile.mkdtemp(prefix=f"readme-block-{index}-"))
            shutil.copy(pki.ca, workdir / "ca.pem")
            if needs_client_cert:
                for name, target in (("app", "client"), ("root", "admin")):
                    certificate, key = pki.clients[name]
                    shutil.copy(certificate, workdir / f"{target}.pem")
                    shutil.copy(key, workdir / f"{target}-key.pem")

        process = subprocess.run(
            [sys.executable, "-c", source.replace("http://127.0.0.1:2379", url).replace(
                "https://127.0.0.1:2379", url
            ).replace('host="127.0.0.1", port=2379', f'host="{host}", port={port}')
             .replace('Client("127.0.0.1", 2379)', f'Client("{host}", {port})')
             .replace('AioClient("127.0.0.1", 2379)', f'AioClient("{host}", {port})')],
            capture_output=True,
            text=True,
            timeout=60,
            env=os.environ,
            cwd=workdir,
            check=False,
        )
    finally:
        import contextlib

        with contextlib.suppress(Exception):
            container.stop(force=True)
        if workdir is not None:
            shutil.rmtree(workdir, ignore_errors=True)
        if pki is not None:
            shutil.rmtree(pki.dir, ignore_errors=True)

    assert process.returncode == 0, (
        f"README block {index} failed\nstdout:\n{process.stdout}\n"
        f"stderr:\n{process.stderr}"
    )
    assert process.stderr.strip() == "", f"README block {index}: stderr noise"
