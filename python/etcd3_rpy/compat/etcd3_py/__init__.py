"""The etcd3-py compatibility layer, part of ``etcd3_rpy.compat``.

``from etcd3_rpy.compat import etcd3_py as etcd3`` gives the module
tree of the old ``etcd3`` distribution: the sync :class:`Client` and
the async :class:`AioClient`, the responses shaped like the gateway's,
the ``Err*`` exceptions and the ``Txn``, ``Watcher``, ``Lease`` and
``Lock`` utilities. Every call runs through the native bridge; the
module is plain Python and needs none of the old client's packages.
"""

from typing import Any

from .baseclient import BaseClient
from .client import Client
from .models import EtcdModel, name_to_model
from .stateful.lock import Lock
from .stateful.transaction import Txn
from .stateful.watch import EventType, Watcher

__version__ = "0.1.6"

__all__ = [
    "__version__",
    "BaseClient",
    "Client",
    "AioClient",
    "Txn",
    "Watcher",
    "Lease",
    "Lock",
    "EventType",
    "EtcdModel",
]


def __getattr__(name: str) -> Any:
    """The lazy exports that would close import cycles at module time."""
    if name == "AioClient":
        from .aio_client import AioClient

        return AioClient
    if name == "Lease":
        from .stateful.lease import Lease

        return Lease
    raise AttributeError("module %r has no attribute %r" % (__name__, name))
