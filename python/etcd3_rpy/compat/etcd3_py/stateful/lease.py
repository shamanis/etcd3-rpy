"""The ``Lease`` utility: grant, renew, revoke.

Ported from etcd3-py master's ``etcd3/stateful/lease.py`` — the
keep-alive loop on a ``threading.Condition``, without 0.1.6's
"release unlocked lock" defect.
"""

import sys
import threading
import time
from typing import Any, Callable

from ..errors import ErrLeaseNotFound
from ..utils import log, retry

__all__ = ["Lease"]


class Lease(object):
    """The lease the client's ``Lease()`` factory returns."""

    def __init__(self, client: Any, ttl: int, ID: int = 0, new: bool = True) -> None:
        self.client = client
        if ttl < 2:
            ttl = 2
        self.grantedTTL = ttl
        if not new and not ID:
            raise TypeError("should provide the lease ID if new=False")
        self._ID = ID
        self.new = new
        self.last_grant: "float | None" = None
        self.keeping = False
        self.last_keep: "float | None" = None
        self._keepalive_error: "Exception | None" = None
        self._keepalive_exc_info: Any = None
        self._keepalive_keep_cb_error: "Exception | None" = None
        self._keepalive_keep_cb_exc_info: Any = None
        self._keepalive_cancel_cb_error: "Exception | None" = None
        self._keepalive_cancel_cb_exc_info: Any = None
        self._thread: "threading.Thread | None" = None
        self._lock = threading.Condition()

    @property
    def ID(self) -> int:
        """The id of the granted lease."""
        return self._ID

    def grant(self) -> Any:
        """Grant the lease, or adopt the existing one by its id."""
        if self.new:
            r = self.client.lease_grant(self.grantedTTL, self.ID)
            self.last_grant = time.time()
            self._ID = r.ID
            return r
        r = self.time_to_live()
        if "TTL" not in r:
            ttl = -1
        else:
            ttl = r.TTL
        if ttl == -1:
            raise ErrLeaseNotFound()
        self.last_grant = time.time() - ttl
        return r

    def time_to_live(self, keys: bool = False) -> Any:
        """The lease information, with its keys on demand."""
        return self.client.lease_time_to_live(self.ID, keys=keys)

    def ttl(self) -> int:
        """The ttl the lease has left."""
        r = self.time_to_live()
        if "TTL" not in r:
            return -1
        return int(r.TTL)

    def alive(self) -> bool:
        """Whether the lease is still alive."""
        return self.ttl() > 0

    def keepalive_once(self) -> Any:
        """Refresh the ttl of the lease once."""
        return self.client.lease_keep_alive_once(self.ID)

    refresh = keepalive_once

    def keepalive(self, keep_cb: "Callable[[], None] | None" = None, cancel_cb: "Callable[[], None] | None" = None) -> None:
        """Start a daemon thread to keep the lease alive."""

        def keepalived() -> None:
            try:
                with self._lock:
                    while self.keeping:
                        retry(self.keepalive_once, max_tries=3, log=log)
                        self.last_keep = time.time()
                        log.debug("keeping lease %d", self.ID)
                        if keep_cb:
                            try:
                                keep_cb()
                            except Exception as exc:  # noqa: BLE001 - reported, not raised
                                log.exception("keep_cb() raised an error")
                                self._keepalive_keep_cb_error = exc
                                self._keepalive_keep_cb_exc_info = sys.exc_info()
                        for _ in range(int(self.grantedTTL / 2.0)):  # keep per grantedTTL/4 seconds
                            if not self.keeping:
                                break
                            self._lock.wait(0.5)
                    log.debug("canceled keeping lease %d", self.ID)
                    if cancel_cb:
                        try:
                            cancel_cb()
                        except Exception as exc:  # noqa: BLE001 - reported, not raised
                            log.exception("cancel_cb() raised an error")
                            self._keepalive_cancel_cb_error = exc
                            self._keepalive_cancel_cb_exc_info = sys.exc_info()
            except Exception as exc:  # noqa: BLE001 - reported, not raised
                log.exception("error occurred while keeping alive lease")
                self._keepalive_error = exc
                self._keepalive_exc_info = sys.exc_info()

        if self.keeping:
            raise RuntimeError("already keeping")
        self.keeping = True
        self._keepalive_error = None
        self._keepalive_exc_info = None
        t = self._thread = threading.Thread(target=keepalived)
        t.daemon = True
        t.start()

    def cancel_keepalive(self, join: bool = True) -> None:
        """Stop keeping the lease alive."""
        self.keeping = False
        with self._lock:
            self._lock.notify_all()
        if join and self._thread and self._thread.is_alive():
            self._thread.join()

    def jammed(self) -> bool:
        """Whether the last keep-alive loop failed to renew."""
        if not self.keeping:
            return False
        return time.time() - (self.last_keep or 0) > self.grantedTTL / 4.0

    def revoke(self) -> Any:
        """Revoke the lease; its keys are deleted."""
        log.debug("revoking lease %d", self.ID)
        self.cancel_keepalive(False)
        return self.client.lease_revoke(self.ID)

    def __enter__(self) -> "Lease":
        self.grant()
        self.keepalive()
        return self

    def __exit__(self, exc_type: Any, exc_val: Any, exc_tb: Any) -> None:
        self.cancel_keepalive()
        self.revoke()
