"""A minimal PKI for the TLS tests, generated with openssl.

The dev image ships openssl; the etcd image has no shell, so the PEM files
are written under the repo's ignored `target/` and mounted into etcd
containers by the host path of the workspace (the same trick the JWT key
fixtures use).

The generated set:

- `ca` — the CA the server certificate is signed with; the tests pass it
  as `ca_cert` and etcd trusts client certificates signed by it;
- `other-ca` — a second CA nobody trusts, for "unknown issuer" scenarios;
- `server` — the etcd server certificate, CN `host.docker.internal`, with
  a SAN covering `host.docker.internal`, `localhost`, `127.0.0.1` and the
  host-gateway IP sibling containers resolve;
- `server-expired` — a server certificate valid in 2025 only;
- clients `root`, `alice`, `nobody` — CN becomes the etcd user name when
  the server checks client certificates;
- `alice-other` — CN `alice`, signed by `other-ca`.
"""

import contextlib
import os
import shutil
import socket
import subprocess
from dataclasses import dataclass, field
from pathlib import Path

# Where etcd containers see the mounted directory.
CONTAINER_DIR = "/pki"

_CLIENT_EXTENSION = (
    "basicConstraints=CA:FALSE\n"
    "keyUsage=digitalSignature,keyEncipherment\n"
    "extendedKeyUsage=clientAuth\n"
)


@dataclass(frozen=True)
class Pki:
    """The generated files, addressed inside the dev container."""

    dir: Path
    host_dir: str
    ca: Path = field(init=False)
    ca_key: Path = field(init=False)
    other_ca: Path = field(init=False)
    server: Path = field(init=False)
    server_key: Path = field(init=False)
    server_expired: Path = field(init=False)
    clients: dict[str, tuple[Path, Path]] = field(init=False)

    def __post_init__(self) -> None:
        object.__setattr__(self, "ca", self.dir / "ca.pem")
        object.__setattr__(self, "ca_key", self.dir / "ca-key.pem")
        object.__setattr__(self, "other_ca", self.dir / "other-ca.pem")
        object.__setattr__(self, "server", self.dir / "server.pem")
        object.__setattr__(self, "server_key", self.dir / "server-key.pem")
        object.__setattr__(self, "server_expired", self.dir / "server-expired.pem")
        object.__setattr__(
            self,
            "clients",
            {name: (self.dir / f"{name}.pem", self.dir / f"{name}-key.pem")
             for name in ("root", "app", "alice", "nobody", "alice-other")},
        )

    def container(self, path: Path) -> str:
        """The path of a generated file inside an etcd container."""
        return f"{CONTAINER_DIR}/{path.name}"

    def mount(self) -> dict[str, dict[str, str]]:
        """The volume mapping that shows the directory to etcd."""
        return {self.host_dir: {"bind": CONTAINER_DIR, "mode": "ro"}}


def _run(*args: str, cwd: Path) -> None:
    subprocess.run(
        ["openssl", *args], check=True, cwd=cwd,
        stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL,
    )


def _key_and_csr(dir_: Path, name: str, common_name: str) -> None:
    _run("genrsa", "-out", f"{name}-key.pem", "2048", cwd=dir_)
    _run("req", "-new", "-key", f"{name}-key.pem", "-subj", f"/CN={common_name}",
         "-out", f"{name}.csr", cwd=dir_)


def _sign(dir_: Path, name: str, ca: str, extension: str) -> None:
    (dir_ / f"{name}.ext").write_text(extension)
    _run("x509", "-req", "-in", f"{name}.csr", "-CA", f"{ca}.pem", "-CAkey", f"{ca}-key.pem",
         "-CAcreateserial", "-days", "3650", "-sha256", "-extfile", f"{name}.ext",
         "-out", f"{name}.pem", cwd=dir_)


def _expired_server_certificate(dir_: Path) -> None:
    """`openssl x509 -req` cannot set the validity dates; `openssl ca` can."""
    database = dir_ / "ca-database"
    database.mkdir()
    (database / "index.txt").touch()
    (database / "serial").write_text("1000\n")
    server_extension = (
        "basicConstraints=CA:FALSE\n"
        "keyUsage=digitalSignature,keyEncipherment\n"
        "extendedKeyUsage=serverAuth\n"
        f"subjectAltName=DNS:host.docker.internal,DNS:localhost,IP:127.0.0.1\n"
    )
    (database / "ca.cnf").write_text(
        f"""[ca]
default_ca = CA_default
[CA_default]
dir = {database}
database = {database}/index.txt
serial = {database}/serial
new_certs_dir = {database}
certificate = {dir_}/ca.pem
private_key = {dir_}/ca-key.pem
default_md = sha256
default_days = 365
policy = policy_any
x509_extensions = server_ext
unique_subject = no
[policy_any]
commonName = supplied
[server_ext]
{server_extension}"""
    )
    _run("ca", "-config", str(database / "ca.cnf"), "-batch",
         "-in", "server.csr", "-out", "server-expired.pem",
         "-startdate", "20250101000000Z", "-enddate", "20260101000000Z", cwd=dir_)


def make_pki() -> Pki:
    """Generate the PKI under the repo's ignored `target/tls-pki/`.

    Returns the paths inside the dev container together with the host
    path for mounting them into etcd containers.
    """
    import docker  # testcontainers already pulled the SDK in

    directory = Path(__file__).resolve().parents[1] / "target" / "tls-pki"
    shutil.rmtree(directory, ignore_errors=True)
    directory.mkdir(parents=True)

    sans = ["DNS:localhost", "IP:127.0.0.1"]
    try:
        sans.append("DNS:host.docker.internal")
        sans.append(f"IP:{socket.gethostbyname('host.docker.internal')}")
    except socket.gaierror:
        # A native Linux engine (GitHub runners): the containers and the
        # host share the default bridge gateway, so clients may use it.
        try:
            import docker

            network = docker.from_env().networks.get("bridge")
            sans.append(f"IP:{network.attrs['IPAM']['Config'][0]['Gateway']}")
        except Exception:  # noqa: BLE001 - the address list stays minimal
            pass
    server_extension = (
        "basicConstraints=CA:FALSE\n"
        "keyUsage=digitalSignature,keyEncipherment\n"
        "extendedKeyUsage=serverAuth\n"
        f"subjectAltName={','.join(sans)}\n"
    )

    # The CA carries its basic constraints and key usage explicitly: the
    # strict X.509 verification that Python 3.13 enables by default
    # refuses a root certificate without the key usage extension.
    for ca, common_name in (("ca", "etcd3-rpy test CA"), ("other-ca", "etcd3-rpy other CA")):
        _key_and_csr(directory, ca, common_name)
        _run("req", "-x509", "-new", "-key", f"{ca}-key.pem", "-sha256", "-days", "3650",
             "-subj", f"/CN={common_name}", "-out", f"{ca}.pem",
             "-addext", "basicConstraints=critical,CA:TRUE",
             "-addext", "keyUsage=critical,keyCertSign,cRLSign",
             cwd=directory)
    _key_and_csr(directory, "server", "host.docker.internal")
    _sign(directory, "server", "ca", server_extension)
    for name, common_name in (
        ("root", "root"),
        ("app", "app"),
        ("alice", "alice"),
        ("nobody", "nobody"),
        ("alice-other", "alice"),
    ):
        _key_and_csr(directory, name, common_name)
        _sign(directory, name, "other-ca" if name == "alice-other" else "ca", _CLIENT_EXTENSION)
    _expired_server_certificate(directory)

    name = os.environ.get("HOSTNAME")
    host_dir = None
    if name:
        with contextlib.suppress(Exception):
            import docker

            me = docker.from_env().containers.get(name)
            host_workspace = next(
                (m["Source"] for m in me.attrs["Mounts"] if m["Destination"] == "/workspaces"), None
            )
            if host_workspace:
                host_dir = str(Path(host_workspace) / "target" / "tls-pki")
    if host_dir is None:
        # On a host (GitHub runners, native Linux) the local path is
        # already the host path the etcd container mounts.
        host_dir = str(directory)
    return Pki(dir=directory, host_dir=host_dir)
