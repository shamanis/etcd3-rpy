"""The cluster and maintenance part of the python-etcd3 compatibility:
the members and their changes, the status with its leader, the
defragmentation, the snapshot a file and etcdutl accept, and the alarm
cycle on a quota-limited etcd."""

import hashlib
import os
import tarfile
import io
import time
from pathlib import Path
from urllib.parse import urlsplit
from uuid import uuid4

import pytest

from conftest import CLUSTER_HOST

from etcd3_rpy import EtcdError
from etcd3_rpy.compat import python_etcd3 as compat
from etcd3_rpy.compat.python_etcd3 import etcdrpc

pytestmark = pytest.mark.integration


def a_prefix() -> str:
    return f"/compat-cluster/{uuid4().hex}/"


def compat_client(etcd_url: str, **kwargs):
    parsed = urlsplit(etcd_url)
    return compat.client(host=parsed.hostname, port=parsed.port, **kwargs)


# -- the members ---------------------------------------------------------


def test_members_of_a_single_member_cluster(etcd_url: str) -> None:
    with compat_client(etcd_url) as etcd:
        members = list(etcd.members)
        assert len(members) == 1
        member = members[0]
        assert isinstance(member.id, int) and member.id > 0
        assert member.name
        assert member.peer_urls
        assert member.client_urls
        text = str(member)
        assert str(member.id) in text
        assert "peer urls" in text and "client urls" in text


def test_add_and_remove_a_member(own_cluster) -> None:
    # A membership removal needs the quorum of the grown cluster, so the
    # scenario runs on a private three-member cluster: with one, the
    # removal after `add` would wait forever for the member nobody
    # started.
    url = own_cluster.urls[0]
    etcd = compat_client(url)
    try:
        # A membership change needs the leader healthy for the health
        # interval (5 s) after the cluster start.
        time.sleep(6)
        peer = "http://%s:12380" % CLUSTER_HOST
        added = etcd.add_member([peer])
        assert isinstance(added.id, int)
        assert added.peer_urls == [peer]
        assert added.name == ""
        assert added.client_urls == []
        ids = {member.id for member in etcd.members}
        assert added.id in ids

        etcd.remove_member(added.id)
        ids = {member.id for member in etcd.members}
        assert added.id not in ids
    finally:
        etcd.close()


def test_member_update_of_a_running_member(own_cluster) -> None:
    # `update` on a member nobody started blocks inside etcd itself; a
    # running member answers it.
    url = own_cluster.urls[0]
    etcd = compat_client(url)
    try:
        member = next(iter(etcd.members))
        peer = member.peer_urls[0]
        member.update([peer])
        after = {m.id: m.peer_urls for m in etcd.members}
        assert after[member.id] == [peer]
    finally:
        etcd.close()


# -- maintenance ---------------------------------------------------------


def test_status_names_the_leader(etcd_url: str) -> None:
    with compat_client(etcd_url) as etcd:
        status = etcd.status()
        assert status.version.startswith("3.")
        assert isinstance(status.db_size, int) and status.db_size > 0
        assert isinstance(status.raft_index, int)
        assert isinstance(status.raft_term, int)
        members = {member.id for member in etcd.members}
        assert status.leader is not None
        assert status.leader.id in members
        assert isinstance(status.leader, compat.Member)


def test_defragment_runs(etcd_url: str) -> None:
    with compat_client(etcd_url) as etcd:
        assert etcd.defragment() is None


def test_snapshot_into_a_file(own_etcd_url) -> None:
    container, url = own_etcd_url
    etcd = compat_client(url)
    etcd.put(f"{a_prefix()}snapshot", "data")
    target = Path(__file__).resolve().parents[2] / "target"
    snapshot = target / "compat-snapshot.db"
    # The host path of this workspace's target/, for the etcdutl mount.
    import docker as docker_sdk

    me = docker_sdk.from_env().containers.get(os.environ["HOSTNAME"])
    host_workspace = next(
        m["Source"] for m in me.attrs["Mounts"] if m["Destination"] == "/workspaces"
    )
    try:
        with open(snapshot, "wb") as file_obj:
            etcd.snapshot(file_obj)
        data = snapshot.read_bytes()
        assert len(data) > 32
        assert hashlib.sha256(data[:-32]).digest() == data[-32:]

        # etcdutl accepts the file as the database backup it is.
        runner = docker_sdk.from_env().containers.create(
            "gcr.io/etcd-development/etcd:v3.5.36",
            [
                "etcdutl",
                "snapshot",
                "status",
                "--write-out",
                "json",
                "/snap/compat-snapshot.db",
            ],
            volumes={f"{host_workspace}/target": {"bind": "/snap", "mode": "ro"}},
        )
        try:
            runner.start()
            exit_code = runner.wait(timeout=60)["StatusCode"]
            logs = runner.logs().decode()
        finally:
            runner.remove(force=True)
        assert exit_code == 0, logs
    finally:
        snapshot.unlink(missing_ok=True)


# -- the alarms ----------------------------------------------------------


def test_a_healthy_cluster_has_no_alarms(etcd_url: str) -> None:
    with compat_client(etcd_url) as etcd:
        assert list(etcd.list_alarms()) == []
        assert etcd.disarm_alarm() == []


def test_unknown_alarm_type_is_a_value_error(etcd_url: str) -> None:
    with compat_client(etcd_url) as etcd:
        with pytest.raises(ValueError, match="Unknown alarm type"):
            list(etcd.list_alarms(alarm_type="on fire"))


def test_disarm_alarm_without_a_member_disarms_every_alarm(
    quota_etcd_url: str,
) -> None:
    with compat_client(quota_etcd_url) as etcd:
        prefix = a_prefix()
        blob = b"x" * 1_000_000
        for index in range(100):
            try:
                etcd.put(f"{prefix}{index}", blob)
            except EtcdError:
                break
        else:
            raise AssertionError("the quota never tripped")
        alarms = list(etcd.list_alarms())
        assert len(alarms) == 1
        assert alarms[0].alarm_type == etcdrpc.NOSPACE
        assert alarms[0].member_id > 0

        disarmed = etcd.disarm_alarm()
        assert len(disarmed) == 1
        assert disarmed[0].alarm_type == etcdrpc.NOSPACE
        assert disarmed[0].member_id == alarms[0].member_id
        assert list(etcd.list_alarms()) == []
        # Disarming frees no space: the next write trips NOSPACE again.
        with pytest.raises(EtcdError):
            etcd.put(f"{prefix}after", blob)


def test_a_member_without_alarms_yields_nothing(etcd_url: str) -> None:
    with compat_client(etcd_url) as etcd:
        member = next(iter(etcd.members))
        assert list(member.active_alarms) == []
