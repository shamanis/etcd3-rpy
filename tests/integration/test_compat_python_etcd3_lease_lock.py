"""The lease and lock part of the python-etcd3 compatibility: the lease
object keyed by id, the expirations, and the distributed lock with its
contention, handover, expiry and manual refresh — against a real etcd.
The waits are bounded: a regression must fail, not hang."""

import threading
import time
from urllib.parse import urlsplit
from uuid import uuid4

import pytest

from etcd3_rpy import EtcdLeaseExpired
from etcd3_rpy.compat import python_etcd3 as compat

pytestmark = pytest.mark.integration


def a_name() -> str:
    return f"compat-lease/{uuid4().hex}"


def compat_client(etcd_url: str, **kwargs):
    parsed = urlsplit(etcd_url)
    return compat.client(host=parsed.hostname, port=parsed.port, **kwargs)


def hold_for(etcd, name: str, seconds: float) -> "compat.Lock":
    """A lock held on a background thread, released after ``seconds``."""
    lock = etcd.lock(name, ttl=60)
    assert lock.acquire() is True
    timer = threading.Timer(seconds, lock.release)
    timer.start()
    return lock


# -- leases --------------------------------------------------------------


def test_grant_answers_with_the_chosen_ttl(etcd_url: str) -> None:
    with compat_client(etcd_url) as etcd:
        lease = etcd.lease(5)
        assert isinstance(lease.id, int) and lease.id > 0
        assert isinstance(lease.ttl, int)
        assert lease.ttl == 5
        etcd.revoke_lease(lease.id)

        minimum = etcd.lease(0)
        assert minimum.ttl >= 2  # etcd raises a ttl below its minimum
        etcd.revoke_lease(minimum.id)


def test_refresh_returns_one_renewal(etcd_url: str) -> None:
    with compat_client(etcd_url) as etcd:
        lease = etcd.lease(10)
        renewals = lease.refresh()
        assert len(renewals) == 1
        assert renewals[0].ID == lease.id
        assert renewals[0].TTL == lease.ttl
        same = list(etcd.refresh_lease(lease.id))
        assert len(same) == 1
        assert same[0].ID == lease.id
        etcd.revoke_lease(lease.id)


def test_lease_keys_and_remaining_ttl(etcd_url: str) -> None:
    with compat_client(etcd_url) as etcd:
        lease = etcd.lease(10)
        key = f"{a_name()}/key"
        etcd.put(key, "v", lease=lease)
        assert lease.keys == [key.encode()]
        assert 0 < lease.remaining_ttl <= lease.granted_ttl == 10
        etcd.revoke_lease(lease.id)


def test_a_gone_lease(etcd_url: str) -> None:
    with compat_client(etcd_url) as etcd:
        lease = etcd.lease(5)
        key = f"{a_name()}/gone"
        etcd.put(key, "v", lease=lease)
        etcd.revoke_lease(lease.id)
        assert lease.remaining_ttl == -1
        assert lease.keys == []
        renewals = lease.refresh()
        assert len(renewals) == 1
        assert renewals[0].TTL == 0
        assert renewals[0].ID == lease.id
        with pytest.raises(EtcdLeaseExpired):
            lease.revoke()
        assert etcd.get(key) == (None, None)


def test_duplicate_lease_id_is_precondition_failed(etcd_url: str) -> None:
    with compat_client(etcd_url) as etcd:
        lease = etcd.lease(10)
        with pytest.raises(compat.PreconditionFailedError):
            etcd.lease(10, lease_id=lease.id)
        etcd.revoke_lease(lease.id)


def test_get_lease_info_by_id(etcd_url: str) -> None:
    with compat_client(etcd_url) as etcd:
        lease = etcd.lease(15)
        info = etcd.get_lease_info(lease.id)
        assert info.ID == lease.id
        assert info.grantedTTL == 15
        assert 0 < info.TTL <= 15
        etcd.revoke_lease(lease.id)
        gone = etcd.get_lease_info(lease.id)
        assert gone.TTL == -1


# -- the lock ------------------------------------------------------------


def test_a_free_lock_is_acquired(etcd_url: str) -> None:
    with compat_client(etcd_url) as etcd:
        lock = etcd.lock(a_name(), ttl=60)
        assert lock.acquire() is True
        assert lock.is_acquired() is True
        value, _ = etcd.get(lock.key)
        assert value == lock.uuid
        assert lock.release() is True
        assert lock.is_acquired() is False


def test_a_held_lock_times_out(etcd_url: str) -> None:
    with compat_client(etcd_url) as etcd:
        name = a_name()
        hold_for(etcd, name, 5)
        started = time.monotonic()
        waiter = etcd.lock(name, ttl=60)
        assert waiter.acquire(timeout=1) is False
        elapsed = time.monotonic() - started
        assert 0.8 < elapsed < 4


def test_a_zero_timeout_is_one_attempt(etcd_url: str) -> None:
    with compat_client(etcd_url) as etcd:
        name = a_name()
        hold_for(etcd, name, 5)
        started = time.monotonic()
        assert etcd.lock(name).acquire(timeout=0) is False
        assert time.monotonic() - started < 1


def test_a_released_lock_is_taken_by_the_waiter(etcd_url: str) -> None:
    with compat_client(etcd_url) as etcd:
        name = a_name()
        hold_for(etcd, name, 1)
        started = time.monotonic()
        waiter = etcd.lock(name, ttl=60)
        assert waiter.acquire(timeout=5) is True
        elapsed = time.monotonic() - started
        assert elapsed < 3
        assert waiter.release() is True


def test_an_expired_owner_lease_frees_the_lock(etcd_url: str) -> None:
    with compat_client(etcd_url) as etcd:
        name = a_name()
        holder = etcd.lock(name, ttl=2)
        assert holder.acquire() is True
        waiter = etcd.lock(name, ttl=60)
        assert waiter.acquire(timeout=10) is True
        assert holder.is_acquired() is False
        waiter.release()


def test_exactly_one_of_three_waiters_wins(etcd_url: str) -> None:
    with compat_client(etcd_url) as etcd:
        name = a_name()
        hold_for(etcd, name, 1)
        results = {}

        def try_acquire(index: int) -> None:
            lock = etcd.lock(name, ttl=60)
            results[index] = lock.acquire(timeout=5)

        threads = [
            threading.Thread(target=try_acquire, args=(index,))
            for index in range(3)
        ]
        for thread in threads:
            thread.start()
        for thread in threads:
            thread.join(15)
            assert not thread.is_alive(), "a waiter did not finish in time"
        assert sorted(results.values(), reverse=True) == [True, False, False]


def test_manual_refresh_keeps_the_lock(etcd_url: str) -> None:
    with compat_client(etcd_url) as etcd:
        name = a_name()
        lock = etcd.lock(name, ttl=2)
        assert lock.acquire() is True
        deadline = time.monotonic() + 3
        while time.monotonic() < deadline:
            time.sleep(0.5)
            assert lock.refresh()  # the renewal list is not empty
            assert lock.is_acquired() is True
        assert lock.release() is True


def test_without_refresh_the_lock_expires(etcd_url: str) -> None:
    with compat_client(etcd_url) as etcd:
        name = a_name()
        lock = etcd.lock(name, ttl=2)
        assert lock.acquire() is True
        time.sleep(4)
        assert lock.is_acquired() is False
        # and the expired lock is available again
        assert etcd.lock(name, ttl=60).acquire(timeout=0) is True


def test_a_non_owner_cannot_release(etcd_url: str) -> None:
    with compat_client(etcd_url) as etcd:
        name = a_name()
        hold_for(etcd, name, 5)
        stranger = etcd.lock(name, ttl=60)
        assert stranger.release() is False
        value, _ = etcd.get(f"/locks/{name}")
        assert value is not None


def test_the_context_manager_acquires_and_releases(etcd_url: str) -> None:
    with compat_client(etcd_url) as etcd:
        name = a_name()
        with etcd.lock(name, ttl=60) as lock:
            assert lock.is_acquired() is True
        assert lock.is_acquired() is False


def test_a_lock_without_a_client_is_refused() -> None:
    with pytest.raises(ValueError):
        compat.Lock("somename")


def test_refresh_without_acquiring_is_a_value_error(etcd_url: str) -> None:
    with compat_client(etcd_url) as etcd:
        lock = etcd.lock(a_name(), ttl=60)
        with pytest.raises(ValueError, match="No lease associated"):
            lock.refresh()
