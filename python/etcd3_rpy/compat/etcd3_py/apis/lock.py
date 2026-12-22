"""The lock API mixin.

The server-side ``lock()``/``unlock()`` (the v3lock service) are not
provided — the bridge has no such operations. The mixin stays as an
empty base so ``from etcd3.apis.lock import LockAPI`` and ``isinstance``
checks keep working; the usable lock is
:class:`~.stateful.lock.Lock`.
"""

from .base import BaseAPI

__all__ = ["LockAPI"]


class LockAPI(BaseAPI):
    """Empty on purpose: the server-side lock service is not provided."""
