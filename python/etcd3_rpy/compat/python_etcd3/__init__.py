"""The python-etcd3 compatibility layer.

Import it under its own name::

    from etcd3_rpy.compat import python_etcd3 as etcd3

and the code written for python-etcd3 0.12.0 keeps working: the module
names, the client, the transactions with comparison operators, the
tuples of value and metadata, the lock, the lease, the watch forms and
the exception names are all here. The import name ``etcd3`` itself
belongs to the old clients, which keep working side by side — that is
why the package carries the project's name instead.
"""

from . import etcdrpc as etcdrpc
from . import events as events
from . import exceptions as exceptions
from . import leases as leases
from . import locks as locks
from . import members as members
from . import transactions as transactions
from . import utils as utils
from . import watch as watch
from .client import (
    Alarm as Alarm,
    Etcd3Client as Etcd3Client,
    KVMetadata as KVMetadata,
    Status as Status,
    Transactions as Transactions,
    client as client,
)
from .events import DeleteEvent as DeleteEvent, Event as Event, PutEvent as PutEvent
from .exceptions import (
    ConnectionFailedError as ConnectionFailedError,
    ConnectionTimeoutError as ConnectionTimeoutError,
    Etcd3Exception as Etcd3Exception,
    InternalServerError as InternalServerError,
    PreconditionFailedError as PreconditionFailedError,
    RevisionCompactedError as RevisionCompactedError,
    WatchTimedOut as WatchTimedOut,
)
from .leases import Lease as Lease
from .locks import Lock as Lock
from .members import Member as Member
from .watch import WatchResponse as WatchResponse

__all__ = [
    # the client factory and its companions
    "client",
    "Etcd3Client",
    "Transactions",
    "KVMetadata",
    "Status",
    "Alarm",
    # modules
    "etcdrpc",
    "events",
    "exceptions",
    "leases",
    "locks",
    "members",
    "transactions",
    "utils",
    "watch",
    # objects
    "Lease",
    "Lock",
    "Member",
    "Event",
    "PutEvent",
    "DeleteEvent",
    "WatchResponse",
    # exceptions
    "Etcd3Exception",
    "WatchTimedOut",
    "InternalServerError",
    "ConnectionFailedError",
    "ConnectionTimeoutError",
    "PreconditionFailedError",
    "RevisionCompactedError",
]
