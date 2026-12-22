"""The distributed lock of python-etcd3, on native transactions.

python-etcd3 drove the retry loop with tenacity; the loop is a dozen
lines of plain Python here, and the behaviour is the same: every attempt
grants its own lease, a waiting attempt watches the lock key and retries
while its timeout lasts, and a holder that stops refreshing loses the
lock together with its lease — there is no background renewal.
"""

import time
import types
import uuid
from typing import TYPE_CHECKING, Any

from . import exceptions

if TYPE_CHECKING:
    from etcd3_rpy.compat.python_etcd3.client import Etcd3Client
    from etcd3_rpy.compat.python_etcd3.leases import Lease

__all__ = ["Lock"]


class Lock:
    """A distributed lock.

    This can be used as a context manager, with the lock being acquired
    and released as you would expect::

        etcd = etcd3.client()

        # create a lock that expires after 20 seconds
        with etcd.lock('toot', ttl=20) as lock:
            # do something that requires the lock
            print(lock.is_acquired())

            # refresh the timeout on the lease
            lock.refresh()

    :param name: name of the lock; the key becomes ``/locks/<name>``
    :param ttl: seconds the lock lives without a :meth:`refresh`
    """

    lock_prefix = "/locks/"

    def __init__(
        self,
        name: str,
        ttl: int = 60,
        etcd_client: "Etcd3Client | None" = None,
    ) -> None:
        self.name = name
        self.ttl = ttl
        if etcd_client is None:
            raise ValueError(
                "Lock requires an etcd client — pass one, or create the "
                "lock with client.lock()"
            )
        self.etcd_client: Etcd3Client = etcd_client
        self.key = self.lock_prefix + self.name
        self.lease: Lease | None = None
        # Stored as bytes, since it avoids having to decode each time we
        # need to compare.
        self.uuid = uuid.uuid1().bytes

    def acquire(self, timeout: float | None = 10) -> bool:
        """Acquire the lock.

        :param timeout: maximum time to wait before returning; ``None``
            means forever, any other value equal or greater than 0 is
            the number of seconds. ``timeout=0`` is one attempt.
        :returns: ``True`` if the lock has been acquired, else ``False``.
        """
        deadline = None if timeout is None else time.monotonic() + timeout
        while True:
            self.lease = self.etcd_client.lease(self.ttl)
            success, _ = self.etcd_client.transaction(
                compare=[self.etcd_client.transactions.create(self.key) == 0],
                success=[
                    self.etcd_client.transactions.put(
                        self.key, self.uuid, lease=self.lease
                    )
                ],
                failure=[self.etcd_client.transactions.get(self.key)],
            )
            if success is True:
                return True
            self.lease = None
            if deadline is None:
                remaining = None
            else:
                remaining = deadline - time.monotonic()
                if remaining <= 0:
                    return False
            # Wait for the key to change — the way the tenacity wait of
            # python-etcd3 did — then try again while time remains.
            try:
                self.etcd_client.watch_once(self.key, timeout=remaining)
            except exceptions.WatchTimedOut:
                pass
            if deadline is not None and deadline - time.monotonic() <= 0:
                return False

    def release(self) -> bool:
        """Release the lock, unless it is no longer ours."""
        success, _ = self.etcd_client.transaction(
            compare=[
                self.etcd_client.transactions.value(self.key) == self.uuid
            ],
            success=[self.etcd_client.transactions.delete(self.key)],
            failure=[],
        )
        return success

    def refresh(self) -> "list[Any]":
        """Refresh the time to live on this lock."""
        if self.lease is not None:
            return self.lease.refresh()
        raise ValueError(
            "No lease associated with this lock - have you acquired "
            "the lock yet?"
        )

    def is_acquired(self) -> bool:
        """Check if this lock is currently acquired."""
        holder, _ = self.etcd_client.get(self.key)
        if holder is None:
            return False
        return holder == self.uuid

    def __enter__(self) -> "Lock":
        self.acquire()
        return self

    def __exit__(
        self,
        exception_type: type[BaseException] | None,
        exception_value: BaseException | None,
        traceback: types.TracebackType | None,
    ) -> None:
        self.release()
