"""The cluster, maintenance and auth surface of the etcd3-py layer."""

from typing import Any

import pytest

from conftest import CLUSTER_HOST, HOST_ADDRESS

from etcd3_rpy.compat import etcd3_py as etcd3
from etcd3_rpy.compat.etcd3_py import models
from etcd3_rpy.compat.etcd3_py.errors import (
    ErrInvalidAuthMgmt,
    ErrMemberBadURLs,
    ErrMemberNotFound,
    ErrPermissionDenied,
    ErrPermissionNotGranted,
    ErrRoleAlreadyExist,
    ErrRoleNotGranted,
    ErrRoleNotFound,
    ErrRootUserNotExist,
    ErrUserAlreadyExist,
    ErrUserEmpty,
    ErrUserNotFound,
)

pytestmark = pytest.mark.integration


@pytest.fixture(scope="module")
def client(etcd_url: str) -> etcd3.Client:
    host, port = etcd_url.split("//", 1)[1].split(":")
    return etcd3.Client(host, int(port))


def _host_port(url: str) -> "tuple[str, int]":
    host, port = url.split("//", 1)[1].split(":")
    return host, int(port)


def test_the_member_list(client: etcd3.Client) -> None:
    r = client.member_list()
    assert r.members
    member = r.members[0]
    assert member.name
    assert member.peerURLs
    assert member.ID != 0
    assert r.header.revision > 0
    assert r.header.cluster_id != 0


def _settle(client: etcd3.Client, seconds: float = 6.0) -> None:
    """A membership change needs the leader healthy for the health
    interval (5 s) after the cluster start, as the other suites wait."""
    import time

    time.sleep(seconds)
    client.status()


def test_the_member_update(own_cluster: Any) -> None:
    # `update` on a member nobody started blocks inside etcd itself; a
    # running member answers it.
    host, port = _host_port(own_cluster.nodes["o0"].url)
    local = etcd3.Client(host, port, timeout=10)
    try:
        _settle(local)
        member = local.member_list().members[0]
        peer = member.peerURLs[0]
        r = local.member_update(member.ID, [peer])
        assert any(m.ID == member.ID and m.peerURLs == [peer] for m in r.members)
    finally:
        local.close()


def test_the_member_add_and_remove(own_cluster: Any) -> None:
    host, port = _host_port(own_cluster.nodes["o0"].url)
    local = etcd3.Client(host, port, timeout=10)
    try:
        _settle(local)
        import socket

        with socket.socket() as sock:
            sock.bind(("127.0.0.1", 0))
            free = sock.getsockname()[1]
        peer = "http://%s:%d" % (CLUSTER_HOST, free)
        added = local.member_add([peer])
        assert added.member.ID != 0
        assert added.member.peerURLs == [peer]
        ids = [m.ID for m in added.members]
        assert added.member.ID in ids
        removed = local.member_remove(added.member.ID)
        assert added.member.ID not in [m.ID for m in removed.members]
    finally:
        local.close()


def test_the_member_errors(client: etcd3.Client) -> None:
    with pytest.raises(ErrMemberNotFound):
        client.member_remove(12345)
    with pytest.raises(ErrMemberNotFound):
        client.member_update(12345, ["http://h:2380"])
    with pytest.raises(ErrMemberBadURLs):
        client.member_add(["not a url"])


def test_the_status(client: etcd3.Client) -> None:
    status = client.status()
    assert status.version.startswith("3.")
    assert status.leader == client.member_list().members[0].ID
    assert status.raftIndex > 0
    fields = set(models.etcdserverpbStatusResponse._fields)
    assert fields == {"header", "version", "dbSize", "leader", "raftIndex", "raftTerm"}


def test_the_version_and_the_health(client: etcd3.Client) -> None:
    version = client.version()
    assert version.etcdserver.startswith("3.5")
    assert version.etcdcluster.startswith("3.")
    assert client.health() == "true"


def test_the_snapshot(client: etcd3.Client) -> None:
    chunks = list(client.snapshot())
    assert chunks
    blob = b"".join(chunk.blob for chunk in chunks)
    assert len(blob) > 0
    assert len(chunks[-1].blob) == 32  # the trailing SHA-256


def test_the_alarms(client: etcd3.Client, quota_etcd_url: str) -> None:
    host, port = _host_port(quota_etcd_url)
    quota = etcd3.Client(host, port, timeout=30)
    try:
        assert quota.alarm_get(0).alarms is None
        _fill_the_quota(quota)
        raised = quota.alarm_get(0)
        assert raised.alarms is not None
        assert raised.alarms[0].alarm == models.etcdserverpbAlarmType.NOSPACE
        disarmed = quota.alarm_deactivate(raised.alarms[0].memberID, models.etcdserverpbAlarmType.NOSPACE)
        assert disarmed.alarms is None
        assert quota.alarm_get(0, models.etcdserverpbAlarmType.CORRUPT).alarms is None
    finally:
        _drain_the_quota(quota)
        quota.close()


def _fill_the_quota(client: etcd3.Client) -> None:
    blob = b"x" * (1024 * 1024)
    for i in range(64):
        try:
            client.put("quota/%04d" % i, blob)
        except Exception:  # noqa: BLE001 - the quota eventually refuses
            break


def _drain_the_quota(client: etcd3.Client) -> None:
    import time

    deadline = time.monotonic() + 60
    while time.monotonic() < deadline:
        try:
            client.delete_range("quota/", prefix=True)
            revision = client.status().header.revision
            client.compact(revision)
            if client.alarm_get(0).alarms is None:
                return
        except Exception:  # noqa: BLE001 - retry until the space is freed
            time.sleep(0.5)


def test_the_absent_methods(client: etcd3.Client) -> None:
    for name in ("hash", "alarm_activate", "lock", "unlock", "call_rpc", "authenticate", "metrics", "metrics_raw"):
        assert not hasattr(client, name), name
    with pytest.raises(NotImplementedError) as excinfo:
        client.alarm(0, models.AlarmRequestAlarmAction.ACTIVATE)
    assert "alarm" in str(excinfo.value)


def test_the_auth_enable_needs_the_root(client: etcd3.Client) -> None:
    with pytest.raises(ErrRootUserNotExist):
        client.auth_enable()


def test_the_users_and_roles(auth_urls: "list[str]") -> None:
    host, port = _host_port(auth_urls[0])
    root = etcd3.Client(host, port, username="root", password="rootpw", timeout=10)
    try:
        user = root.user_get("alice")
        assert user.roles == ["writer"]
        role = root.role_get("writer")
        perm_types = {p.permType for p in role.perm}
        assert models.authpbPermissionType.READWRITE in perm_types
        assert "w/" in [p.key.decode() for p in role.perm]
        users = root.user_list()
        assert "alice" in users.users
        assert users.header.revision > 0
        roles = root.role_list()
        assert "writer" in roles.roles
        assert roles.header.revision > 0
    finally:
        root.close()


def test_the_read_permission_reads_the_empty_enum(auth_urls: "list[str]") -> None:
    host, port = _host_port(auth_urls[0])
    root = etcd3.Client(host, port, username="root", password="rootpw", timeout=10)
    try:
        role = root.role_get("reader")
        read = [p for p in role.perm if p.key.decode() == "r/"]
        assert read
        # READ is the zero enum: the gateway omitted it, the decode
        # reads the field as the empty string
        assert read[0].permType == ""
    finally:
        root.close()


def test_the_dup_and_missing_names(auth_urls: "list[str]") -> None:
    host, port = _host_port(auth_urls[0])
    root = etcd3.Client(host, port, username="root", password="rootpw", timeout=10)
    try:
        with pytest.raises(ErrUserAlreadyExist):
            root.user_add("alice", "x")
        with pytest.raises(ErrRoleAlreadyExist):
            root.role_add("writer")
        with pytest.raises(ErrUserNotFound):
            root.user_get("nobody")
        with pytest.raises(ErrRoleNotFound):
            root.role_get("norole")
        with pytest.raises(ErrUserNotFound):
            root.user_delete("nobody")
        with pytest.raises(ErrRoleNotFound):
            root.role_delete("norole")
    finally:
        root.close()


def test_the_grant_and_revoke(auth_urls: "list[str]") -> None:
    host, port = _host_port(auth_urls[0])
    root = etcd3.Client(host, port, username="root", password="rootpw", timeout=10)
    try:
        with pytest.raises(ErrRoleNotFound):
            root.user_grant_role("alice", "norole")
        with pytest.raises(ErrRoleNotGranted):
            root.user_revoke_role("alice", "norole")
        with pytest.raises(ErrInvalidAuthMgmt):
            root.user_revoke_role("root", "root")
        root.role_add("compat-tmp")
        root.user_grant_role("alice", "compat-tmp")
        root.role_grant_permission("compat-tmp", "tmp/", models.authpbPermissionType.WRITE)
        root.role_revoke_permission("compat-tmp", "tmp/")
        with pytest.raises(ErrPermissionNotGranted):
            root.role_revoke_permission("compat-tmp", "tmp/")
        role = root.role_get("compat-tmp")
        assert role.perm is None or "tmp/" not in [p.key.decode() for p in role.perm]
        root.user_revoke_role("alice", "compat-tmp")
        root.role_delete("compat-tmp")
    finally:
        try:
            root.role_delete("compat-tmp")
        except Exception:  # noqa: BLE001 - already gone
            pass
        root.close()


def test_the_identity_rules(auth_urls: "list[str]") -> None:
    host, port = _host_port(auth_urls[1])
    plain = etcd3.Client(host, port, timeout=10)
    try:
        with pytest.raises(ErrUserEmpty):
            plain.put("authz", "v")
    finally:
        plain.close()
    host, port = _host_port(auth_urls[0])
    writer = etcd3.Client(host, port, username="alice", password="alicepw", timeout=10)
    reader = etcd3.Client(host, port, username="bob", password="bobpw", timeout=10)
    try:
        writer.put("w/allowed", "v")
        with pytest.raises(ErrPermissionDenied):
            reader.put("r/denied", "v")
        with pytest.raises(ErrPermissionDenied):
            writer.user_list()
    finally:
        writer.close()
        reader.close()


def test_the_permission_revoke_by_prefix(auth_urls: "list[str]") -> None:
    host, port = _host_port(auth_urls[0])
    root = etcd3.Client(host, port, username="root", password="rootpw", timeout=10)
    try:
        root.role_add("compat-pfx")
        root.role_grant_permission("compat-pfx", "tmp2/", models.authpbPermissionType.WRITE, prefix=True)
        granted = root.role_get("compat-pfx")
        assert "tmp2/" in [p.key.decode() for p in granted.perm]
        root.role_revoke_permission("compat-pfx", "tmp2/", prefix=True)
        revoked = root.role_get("compat-pfx")
        assert revoked.perm is None or "tmp2/" not in [p.key.decode() for p in revoked.perm]
        root.role_delete("compat-pfx")
    finally:
        try:
            root.role_delete("compat-pfx")
        except Exception:  # noqa: BLE001 - already gone
            pass
        root.close()
