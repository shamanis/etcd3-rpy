"""The ``Lock`` utility: the kazoo-style recipe over etcd.

Ported from etcd3-py's ``etcd3/stateful/lock.py``: the lock key holds
an identity on a kept lease, waiting watchers watch it, and the
reentrant modes count holders in a key next to it.
"""

import os
import socket
import tempfile
import threading
import uuid
from typing import Any

from ..errors import ErrLeaseNotFound
from ..utils import log
from .transaction import Txn
from .watch import EventType

__all__ = ["EtcdLockError", "EtcdLockAcquireTimeout", "Lock"]

# A stable per-process identifier, in place of upstream's thread introspection.
_ident = threading.get_ident()


class EtcdLockError(Exception):
    """The lock key cannot be taken over."""


class EtcdLockAcquireTimeout(Exception):
    """The acquire timeout passed while another holder kept the lock."""


class Lock(object):
    """The distributed lock the client's ``Lock()`` factory returns.

    Locking recipe for etcd, inspired by the kazoo recipe for zookeeper.
    """

    DEFAULT_LOCK_TTL = 60
    HOST = "host"
    PROCESS = "process"
    THREAD = "thread"

    def __init__(
        self,
        client: Any,
        lock_name: str,
        lock_ttl: int = DEFAULT_LOCK_TTL,
        reentrant: Any = None,
        lock_prefix: str = "_locks",
    ) -> None:
        self.client = client
        self.name = lock_name
        self.lock_ttl = lock_ttl
        self.lock_prefix = lock_prefix
        self.reentrant = reentrant
        self.uuid = self._get_uuid()
        if isinstance(self.uuid, str):
            self.uuid = self.uuid.encode("utf-8")
        self.lock_key = "{}/{}".format(lock_prefix, lock_name)  # the key of the lock
        self.holders_key = self.lock_key + "/holders"  # the key of holders-count
        self.is_taken = False  # whether the lock is taken by someone
        self.lease: Any = None
        self.__holders_lease: Any = None
        self._watcher: Any = None
        log.debug("Initiating lock for %s with uuid %s", self.lock_key, self.uuid)

    def _get_uuid(self) -> bytes:
        """The identity of this holder, by the reentrant mode."""
        hostname = socket.gethostname()
        if self.reentrant is None:
            identity = "%s:%s" % (hostname, uuid.uuid4().hex[:8])
        elif self.reentrant == self.PROCESS:
            identity = "%s:proc:%s" % (hostname, os.getpid())
        elif self.reentrant == self.THREAD:
            identity = "%s:thrd:%s" % (hostname, _ident)
        elif self.reentrant == self.HOST:
            identity = "%s:host:%s" % (hostname, socket.gethostbyname(hostname))
        else:
            raise TypeError("unknown reentrant type, expect one of Lock.HOST, Lock.PROCESS, Lock.THREAD")
        uuid_bytes = identity.encode("utf-8")
        if self.reentrant == self.HOST:
            uuid_bytes = self._get_global_uuid(self.name, uuid_bytes)
        return uuid_bytes

    @staticmethod
    def _get_global_uuid(name: str, uuid_bytes: bytes) -> bytes:
        """A uuid shared by the processes of this host, in a temp file."""
        path = tempfile.gettempdir() + "/" + name + "_lock"
        while os.path.isdir(path):
            path = path + "_"
        if not os.path.exists(path):
            log.debug("writing host-global uuid to %s", path)
            with open(path, "wb") as f:
                f.write(uuid_bytes)
            return uuid_bytes
        log.debug("reading host-global uuid from %s", path)
        with open(path, "rb") as f:
            return f.read()

    def _get_locker(self) -> Any:
        """The current holder's key-value, or None."""
        r = self.client.range(self.lock_key).kvs
        return r[0] if r else None

    def _holders_lease(self) -> Any:
        if self.__holders_lease:
            return self.__holders_lease
        locker = self._get_locker()
        if locker:
            self.__holders_lease = locker.lease
        return self.__holders_lease

    def holders(self) -> int:
        """How many holders are holding the lock."""
        if not self.reentrant:
            if self._get_locker():
                return 1
            return 0
        r = self.client.range(self.holders_key).kvs
        if r is not None:
            self.__holders_lease = r[0].lease
            return int(r[0].value)
        lease = self._holders_lease()
        if lease:
            try:
                log.debug("try creating holders count key with lease %d", lease)
                self.client.put(self.holders_key, b"%d" % 0, lease=lease)
            except ErrLeaseNotFound:
                self.__holders_lease = None
        return 0

    def incr_holder(self) -> Any:
        """Increase the holder count by one."""
        n = self.holders()
        t = self.client.Txn()
        t.If(t.key(self.holders_key).value == b"%d" % n)
        t.Then(t.put(self.holders_key, b"%d" % (n + 1), lease=self._holders_lease()))
        r = t.commit()
        if r.succeeded:
            return n + 1
        log.debug("failed to incr holders count")
        return None

    def decr_holder(self) -> Any:
        """Decrease the holder count by one."""
        n = self.holders() or 0
        t = self.client.Txn()
        t.If(t.key(self.holders_key).value == b"%d" % n)
        if n - 1 == 0:
            t.Then(t.delete(self.holders_key))
        else:
            t.Then(t.put(self.holders_key, b"%d" % (n - 1), lease=self._holders_lease()))
        r = t.commit()
        if r.succeeded:
            return n - 1
        log.debug("failed to decr holders count")
        return None

    @property
    def is_acquired(self) -> bool:
        """Whether this holder holds the lock."""
        if not self.is_taken:
            log.debug("Lock not taken")
            return False
        locker = self._get_locker()
        if locker:
            self.is_taken = True
        if locker and locker.value == self.uuid:
            if self.lease and self.lease.keeping:
                return True
        return False

    acquired = is_acquired

    def acquire(
        self, block: bool = True, lock_ttl: "int | None" = None, timeout: "float | None" = None, delete_key: bool = True
    ) -> Any:
        """Acquire the lock; a taken one is waited for or timed out."""
        lock_ttl = self.lock_ttl = lock_ttl or self.lock_ttl
        locker = self._get_locker()
        if locker:
            if not locker.lease:
                if not delete_key:
                    raise EtcdLockError("lock-key %s already exist but with no lease attached" % self.lock_key)
                log.debug("delete lock key that has no expiration")
                self.client.delete_range(locker.key)
            elif locker.value == self.uuid:
                log.debug("we already have the lock")
                if not (self.lease and self.lease.keeping):
                    log.debug("we have the lock but not keeping it, now keep the lease alive")
                    self.__holders_lease = None
                    self.lease = self.client.Lease(self.lock_ttl, locker.lease, new=False)
                    self.lease.grant()
                    self.lease.keepalive()
                    if self.reentrant:
                        log.debug("the lock is reentrant, will incr its holders count")
                        self.incr_holder()
                    self.is_taken = True
                return self
            elif block:
                event = self.wait(locker=locker, timeout=timeout)
                if not event:
                    log.debug("lock acquire wait timeout")
                    raise EtcdLockAcquireTimeout()
            else:
                self.is_taken = True
                return None
        log.debug("writing lock key to %s", self.lock_key)
        if self.lease and self.lease.keeping:  # clean an old lease of ours
            self.lease.revoke()
            self.__holders_lease = None
        self.lease = self.client.Lease(self.lock_ttl)
        self.lease.grant()
        txn = self.client.Txn()
        txn.If(txn.key(self.lock_key).value == self.uuid)
        txn.Else(txn.put(self.lock_key, self.uuid, lease=self.lease.ID))
        r = txn.commit()
        if r.succeeded:
            return self.acquire(block, lock_ttl, timeout, delete_key)
        else:
            self.is_taken = True
            self.lease.keepalive()
            if self.reentrant:
                log.debug("the lock is reentrant, will incr its holders count")
                self.incr_holder()
            log.debug("Lock key written, we got the lock")
        log.debug("Lock acquired (lock_key: %s, value: %s)", self.lock_key, self.uuid)
        return self

    def wait(self, locker: Any = None, timeout: "float | None" = None) -> Any:
        """Wait until the lock can be acquired."""
        locker = locker or self._get_locker()
        if not locker:
            return None
        self._watcher = watcher = self.client.Watcher(key=locker.key, max_retries=0)
        return watcher.watch_once(
            lambda e: e.type == EventType.DELETE or e.value == self.uuid, timeout=timeout
        )

    def release(self) -> None:
        """Release the lock."""
        if self.reentrant:
            n = self.decr_holder()
            if n is not None and n == 0:
                self.lease.revoke()
                self.lease = None
                self.is_taken = False
            else:
                self.lease.cancel_keepalive(join=False)
                self.lease = None
                self.is_taken = True
        else:
            self.lease.revoke()
            self.lease = None
            self.is_taken = False
        log.debug("Lock released (lock_key: %s, value: %s)", self.lock_key, self.uuid)

    def __enter__(self) -> "Lock":
        """Use the lock as a context manager."""
        self.acquire()
        return self

    def __exit__(self, exc_type: Any, exc_val: Any, exc_tb: Any) -> None:
        self.release()
