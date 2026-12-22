"""The API mixins, composed into :class:`~.baseclient.BaseClient`.

The mixins carry the argument checks and the answer shapes; the
transport is the client's :meth:`_run` (a blocking call for the sync
client, a coroutine for the async one). Only relative imports: an
absolute ``etcd3.`` import would hit the real old package.
"""

from .auth import AuthAPI
from .cluster import ClusterAPI
from .extra import ExtraAPI
from .kv import KVAPI
from .lease import LeaseAPI
from .lock import LockAPI
from .maintenance import MaintenanceAPI
from .watch import WatchAPI

__all__ = [
    "AuthAPI",
    "ClusterAPI",
    "ExtraAPI",
    "KVAPI",
    "LeaseAPI",
    "LockAPI",
    "MaintenanceAPI",
    "WatchAPI",
]
