"""The lease, the Lease utility and the Lock of the etcd3-py layer."""

import threading
import time

import pytest

from etcd3_rpy.compat import etcd3_py as etcd3
from etcd3_rpy.compat.etcd3_py.errors import ErrLeaseNotFound
from etcd3_rpy.compat.etcd3_py.stateful.lock import EtcdLockAcquireTimeout, EtcdLockError

pytestmark = pytest.mark.integration


@pytest.fixture(scope="module")
def client(etcd_url: str) -> etcd3.Client:
    host, port = etcd_url.split("//", 1)[1].split(":")
    return etcd3.Client(host, int(port))


def _thread_count() -> int:
    return threading.active_count()


def test_the_lease_grant_forms(client: etcd3.Client) -> None:
    leased = client.lease_grant(5, ID=777001)
    assert leased.ID == 777001
    assert leased.TTL == 5
    minimum = client.lease_grant(1)
    assert minimum.TTL == 2  # etcd raises a TTL below its minimum
    client.lease_revoke(777001)
    client.lease_revoke(minimum.ID)


def test_the_lease_state(client: etcd3.Client) -> None:
    lease = client.lease_grant(30)
    client.put("ls/a", "1", lease=lease.ID)
    client.put("ls/b", "2", lease=lease.ID)
    state = client.lease_time_to_live(lease.ID, keys=True)
    assert state.grantedTTL == 30
    assert {kv.key for kv in state.keys} == {b"ls/a", b"ls/b"}
    client.lease_revoke(lease.ID)


def test_a_gone_lease(client: etcd3.Client) -> None:
    state = client.lease_time_to_live(99999999)
    assert state.TTL == -1
    assert "TTL" in state
    assert state.grantedTTL == 0
    assert state.keys is None
    refreshed = client.lease_keep_alive_once(99999999)
    assert refreshed.TTL == 0
    with pytest.raises(ErrLeaseNotFound) as excinfo:
        client.lease_revoke(99999999)
    assert excinfo.value.code == 5


def test_the_keepalive_once(client: etcd3.Client) -> None:
    lease = client.lease_grant(30)
    r = client.lease_keep_alive_once(lease.ID)
    assert r.TTL > 0
    assert r.ID == lease.ID
    client.lease_revoke(lease.ID)


def test_the_lease_dup_and_too_large(client: etcd3.Client) -> None:
    lease = client.lease_grant(30, ID=777002)
    from etcd3_rpy.compat.etcd3_py.errors import ErrLeaseExist, ErrLeaseTTLTooLarge

    with pytest.raises(ErrLeaseExist):
        client.lease_grant(30, ID=777002)
    with pytest.raises(ErrLeaseTTLTooLarge):
        client.lease_grant(10 ** 10)
    client.lease_revoke(777002)


def test_the_lease_util_renewal(client: etcd3.Client) -> None:
    lease = client.Lease(5)
    lease.grant()
    assert lease.ID > 0
    assert lease.ttl() >= 4  # a second may pass before the read
    assert lease.alive() is True
    renewals: "list[bool]" = []
    lease.keepalive(keep_cb=lambda: renewals.append(True))
    assert lease.keeping is True
    time.sleep(3.2)  # one renewal cycle: grantedTTL/4
    assert lease.alive() is True
    assert lease.keeping is True
    assert renewals
    assert lease.jammed() is False
    lease.cancel_keepalive()
    assert lease.keeping is False
    lease.revoke()
    assert lease.ttl() == -1


def test_the_lease_util_cancel_callback(client: etcd3.Client) -> None:
    lease = client.Lease(5)
    lease.grant()
    cancelled: "list[bool]" = []
    lease.keepalive(cancel_cb=lambda: cancelled.append(True))
    lease.cancel_keepalive()
    assert lease.keeping is False
    assert cancelled == [True]
    lease.revoke()


def test_the_lease_util_context_manager(client: etcd3.Client) -> None:
    with client.Lease(5) as lease:
        assert lease.keeping is True
        client.put("lctx", "v", lease=lease.ID)
        assert client.range("lctx").kvs[0].value == b"v"
    assert lease.keeping is False
    assert lease.ttl() == -1
    assert client.range("lctx").kvs is None


def test_the_lease_util_existing(client: etcd3.Client) -> None:
    granted = client.lease_grant(60, ID=777003)
    adopted = client.Lease(60, ID=777003, new=False)
    r = adopted.grant()
    assert adopted.ID == 777003
    assert r.grantedTTL == 60
    with pytest.raises(ErrLeaseNotFound):
        client.Lease(60, ID=99999998, new=False).grant()
    client.lease_revoke(777003)


def test_the_lease_util_argument_errors(client: etcd3.Client) -> None:
    lease = client.Lease(5)
    lease.grant()
    lease.keepalive()
    with pytest.raises(RuntimeError) as excinfo:
        lease.keepalive()
    assert str(excinfo.value) == "already keeping"
    lease.cancel_keepalive()
    lease.revoke()
    with pytest.raises(TypeError) as excinfo:
        client.Lease(5, new=False)
    assert str(excinfo.value) == "should provide the lease ID if new=False"


def test_the_lease_util_jammed(client: etcd3.Client) -> None:
    lease = client.Lease(5)
    lease.grant()
    assert lease.jammed() is False  # not keeping: nothing to jam
    lease.revoke()


def _threads_stay(before: int) -> None:
    deadline = time.monotonic() + 2
    while time.monotonic() < deadline:
        if _thread_count() <= before:
            return
        time.sleep(0.1)
    raise AssertionError("threads leaked: %d > %d" % (_thread_count(), before))


def test_the_threads_of_the_lease_scenarios(etcd_url: str) -> None:
    before = _thread_count()
    host, port = etcd_url.split("//", 1)[1].split(":")
    client = etcd3.Client(host, int(port))
    lease = client.Lease(5)
    lease.grant()
    lease.keepalive()
    lease.cancel_keepalive()
    lease.revoke()
    client.close()
    _threads_stay(before)


# --- the lock -------------------------------------------------------------


def test_the_lock_acquire_and_release(client: etcd3.Client) -> None:
    lock = client.Lock("res-a", lock_ttl=60)
    acquired = lock.acquire(timeout=10)
    assert acquired is lock
    assert lock.is_acquired is True
    assert lock.holders() == 1
    key = client.range("_locks/res-a").kvs[0]
    assert key.lease > 0  # the lock key lives on a kept lease
    lock.release()
    assert lock.is_acquired is False
    assert lock.holders() == 0


def test_the_lock_taken_without_waiting(client: etcd3.Client) -> None:
    first = client.Lock("res-b", lock_ttl=60)
    first.acquire(timeout=10)
    second = client.Lock("res-b", lock_ttl=60)
    result = second.acquire(block=False)
    assert result is None
    assert second.is_acquired is False
    first.release()


def test_the_lock_acquire_timeout(client: etcd3.Client) -> None:
    first = client.Lock("res-c", lock_ttl=60)
    first.acquire(timeout=10)
    second = client.Lock("res-c", lock_ttl=60)
    started = time.monotonic()
    with pytest.raises(EtcdLockAcquireTimeout):
        second.acquire(timeout=1)
    assert time.monotonic() - started == pytest.approx(1.0, abs=0.5)
    assert second.is_acquired is False
    first.release()


def test_the_lock_waits_for_the_release(client: etcd3.Client) -> None:
    first = client.Lock("res-d", lock_ttl=60)
    first.acquire(timeout=10)
    second = client.Lock("res-d", lock_ttl=60)
    outcome: "dict[str, bool]" = {}

    def contender() -> None:
        outcome["acquired"] = second.acquire(timeout=20) is not None

    worker = threading.Thread(target=contender, daemon=True)
    worker.start()
    time.sleep(1.0)
    first.release()
    worker.join(timeout=15)
    assert outcome.get("acquired") is True
    assert second.is_acquired is True
    second.release()


def test_the_lock_waits_for_the_lease_expiry(client: etcd3.Client) -> None:
    first = client.Lock("res-e", lock_ttl=2)
    first.acquire(timeout=10)
    first.lease.cancel_keepalive()  # stop renewing: the lease expires in 2s
    second = client.Lock("res-e", lock_ttl=30)
    outcome: "dict[str, bool]" = {}

    def contender() -> None:
        outcome["acquired"] = second.acquire(timeout=20) is not None

    worker = threading.Thread(target=contender, daemon=True)
    worker.start()
    worker.join(timeout=15)
    assert outcome.get("acquired") is True
    second.release()


def test_the_lock_key_without_a_lease(client: etcd3.Client) -> None:
    client.put("_locks/res-f", b"stray")
    stray = client.Lock("res-f", lock_ttl=60)
    with pytest.raises(EtcdLockError):
        stray.acquire(delete_key=False)
    cleaned = client.Lock("res-f", lock_ttl=60)
    acquired = cleaned.acquire(timeout=10)
    assert acquired is not None
    cleaned.release()


def test_the_reentrant_process_lock(client: etcd3.Client) -> None:
    first = client.Lock("res-g", lock_ttl=60, reentrant=etcd3.Lock.PROCESS)
    second = client.Lock("res-g", lock_ttl=60, reentrant=etcd3.Lock.PROCESS)
    first.acquire(timeout=10)
    second.acquire(timeout=10)
    assert first.holders() == 2
    assert second.holders() == 2
    first.release()
    assert second.holders() == 1
    second.release()
    assert second.holders() == 0


def test_the_lock_context_manager(client: etcd3.Client) -> None:
    with client.Lock("res-h", lock_ttl=60) as lock:
        assert lock.is_acquired is True
    assert lock.holders() == 0


def test_the_lock_bad_reentrant(client: etcd3.Client) -> None:
    with pytest.raises(TypeError) as excinfo:
        client.Lock("res-i", reentrant="bogus")
    assert str(excinfo.value) == "unknown reentrant type, expect one of Lock.HOST, Lock.PROCESS, Lock.THREAD"


def test_the_threads_of_the_lock_scenarios(etcd_url: str) -> None:
    before = _thread_count()
    host, port = etcd_url.split("//", 1)[1].split(":")
    client = etcd3.Client(host, int(port))
    lock = client.Lock("res-threads", lock_ttl=60)
    lock.acquire(timeout=10)
    lock.release()
    client.close()
    _threads_stay(before)
