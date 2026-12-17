"""The JSON gateway of etcd and the constants of the auth tests: the
fixtures provision the access store over HTTP, so the tests exercise the
library and not their own setup. Imported as a sibling module (the tests
directory is not a package)."""

import base64
import json
import os
import shutil
import subprocess
import time
import urllib.error
import urllib.request
from pathlib import Path
from typing import Any

# Short token TTLs so "token expired" is reachable in seconds. A simple
# token is surely stale after twice the TTL plus a couple of seconds (the
# server sweeps expired tokens once a second); shorter waits flap.
SIMPLE_TOKEN_TTL_ARGS = ("--auth-token-ttl=2",)
STALE_SIMPLE_TOKEN_WAIT = 5.0
JWT_TOKEN_TTL_ARGS = (
    "--auth-token jwt,pub-key=/keys/pub.pem,priv-key=/keys/priv.pem,"
    "sign-method=RS256,ttl=3s",
)
STALE_JWT_TOKEN_WAIT = 7.0

ROOT_PASSWORD = "rootpw"



def _b64(data: bytes) -> str:
    return base64.b64encode(data).decode()


class Gateway:
    """The etcd JSON gateway (`POST /v3/...`) for fixture provisioning.

    Bytes fields are base64-encoded as the gateway expects. The auth token
    goes into the `Authorization` header — in the body it is ignored and
    etcd answers "user name is empty".
    """

    def __init__(self, url: str) -> None:
        self.url = url.rstrip("/")

    def call(self, path: str, token: str | None = None, **body: Any) -> tuple[bool, dict]:
        payload = {key: _b64(value) if isinstance(value, bytes) else value for key, value in body.items()}
        request = urllib.request.Request(
            f"{self.url}/v3/{path}",
            data=json.dumps(payload).encode(),
            headers={"Content-Type": "application/json", **({"Authorization": token} if token else {})},
        )
        try:
            with urllib.request.urlopen(request, timeout=10) as response:
                return True, json.loads(response.read() or b"{}")
        except urllib.error.HTTPError as error:
            raw = error.read()
            try:
                return False, json.loads(raw or b"{}")
            except ValueError:
                return False, {"error": raw.decode(errors="replace")}

    def authenticate(self, user: str, password: str) -> str:
        ok, payload = self.call("auth/authenticate", name=user, password=password)
        if not ok:
            raise AssertionError(f"authenticate {user!r} failed: {payload}")
        return payload["token"]

    def root(self, path: str, **body: Any) -> tuple[bool, dict]:
        """A gateway call as `root`; authenticates fresh — a cached simple
        token dies within the short test TTL."""
        return self.call(path, token=self.authenticate("root", ROOT_PASSWORD), **body)

    def put(self, key: bytes, value: bytes = b"v", **extra: Any) -> tuple[bool, dict]:
        return self.root("kv/put", key=key, value=value, **extra)


def provision_access_store(gateway: Gateway) -> None:
    """Create the shared access store over the gateway and enable auth.

    `root` holds the implicit `root` role; `writer` allows reads and writes
    under `w/`, `reader` only reads under `r/`; `alice` is a writer, `bob`
    a reader, `carol` has no roles at all.
    """
    assert gateway.call("auth/user/add", name="root", password=ROOT_PASSWORD)[0]
    assert gateway.call("auth/user/grant", user="root", role="root")[0]
    assert gateway.call("auth/role/add", name="writer")[0]
    assert gateway.call(
        "auth/role/grant",
        name="writer",
        perm={"permType": "READWRITE", "key": _b64(b"w/"), "range_end": _b64(b"w0")},
    )[0]
    assert gateway.call("auth/role/add", name="reader")[0]
    assert gateway.call(
        "auth/role/grant",
        name="reader",
        perm={"permType": "READ", "key": _b64(b"r/"), "range_end": _b64(b"r0")},
    )[0]
    assert gateway.call("auth/user/add", name="alice", password="alicepw")[0]
    assert gateway.call("auth/user/grant", user="alice", role="writer")[0]
    assert gateway.call("auth/user/add", name="bob", password="bobpw")[0]
    assert gateway.call("auth/user/grant", user="bob", role="reader")[0]
    assert gateway.call("auth/user/add", name="carol", password="carolpw")[0]
    assert gateway.call("auth/enable")[0]


def jwt_keys() -> tuple[Path, str]:
    """A fresh RSA key pair for the JWT token mode.

    The keys live under the repo's ignored `target/`; the etcd image has no
    shell, so they must be mounted from a host path. The dev container's
    workspace mount (`/workspaces`) is resolved through the Docker socket.
    Raises `RuntimeError` when the host path cannot be determined — the
    JWT tests skip in that case.
    """
    keys_dir = Path(__file__).resolve().parents[2] / "target" / "auth-keys"
    shutil.rmtree(keys_dir, ignore_errors=True)
    keys_dir.mkdir(parents=True)
    subprocess.run(
        ["openssl", "genpkey", "-algorithm", "RSA", "-pkeyopt", "rsa_keygen_bits:2048",
         "-out", str(keys_dir / "priv.pem")],
        check=True, stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL,
    )
    subprocess.run(
        ["openssl", "pkey", "-in", str(keys_dir / "priv.pem"), "-pubout", "-out", str(keys_dir / "pub.pem")],
        check=True, stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL,
    )
    import docker  # testcontainers already pulled the SDK in

    me = docker.from_env().containers.get(os.environ["HOSTNAME"])
    host_workspace = next(
        (m["Source"] for m in me.attrs["Mounts"] if m["Destination"] == "/workspaces"), None
    )
    if not host_workspace:
        raise RuntimeError("the dev container workspace mount was not found")
    return keys_dir, str(Path(host_workspace) / "target" / "auth-keys")




# A moment for the server to settle after a stop/start cycle, mirroring the
# restart tests in test_errors.py.
RESTART_SETTLE_SECONDS = 1.0


def wait_healthy(url: str) -> None:
    """Poll `/health` until etcd answers (used after a restart)."""
    for _ in range(100):
        try:
            with urllib.request.urlopen(f"{url}/health", timeout=2) as response:
                if b"true" in response.read():
                    return
        except Exception:  # noqa: BLE001
            time.sleep(0.1)
    raise AssertionError(f"etcd did not become healthy at {url}")
