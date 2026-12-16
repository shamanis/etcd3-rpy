"""Async-first Python client for etcd with a Rust core.

>>> import etcd3_rpy
>>> etcd3_rpy.__version__
'0.0.0'
"""

from etcd3_rpy._native import (  # type: ignore[attr-defined]  # RustPanic is added from Rust
    AsyncClient as AsyncClient,
    AsyncKeepAliveStream as AsyncKeepAliveStream,
    AsyncKv as AsyncKv,
    AsyncLease as AsyncLease,
    AsyncWatch as AsyncWatch,
    AsyncWatchStream as AsyncWatchStream,
    Client as Client,
    KeepAliveStream as KeepAliveStream,
    Lease as Lease,
    LeaseGrantResponse as LeaseGrantResponse,
    LeaseKeepAliveResponse as LeaseKeepAliveResponse,
    LeaseRevokeResponse as LeaseRevokeResponse,
    LeaseTimeToLiveResponse as LeaseTimeToLiveResponse,
    Watch as Watch,
    WatchStream as WatchStream,
    Compare as Compare,
    CompactionResponse as CompactionResponse,
    DeleteResponse as DeleteResponse,
    Event as Event,
    GetResponse as GetResponse,
    KeyValue as KeyValue,
    Kv as Kv,
    PutResponse as PutResponse,
    ResponseHeader as ResponseHeader,
    RustPanic as RustPanic,
    TxnOp as TxnOp,
    TxnResponse as TxnResponse,
    configure as configure,
    prefix_range_end as prefix_range_end,
    version as version,
)
from etcd3_rpy.exceptions import (
    EtcdAuthFailed as EtcdAuthFailed,
    EtcdCompacted as EtcdCompacted,
    EtcdError as EtcdError,
    EtcdInvalidArgument as EtcdInvalidArgument,
    EtcdLeaseExpired as EtcdLeaseExpired,
    EtcdRequestError as EtcdRequestError,
    EtcdRuntimeError as EtcdRuntimeError,
    EtcdServerError as EtcdServerError,
    EtcdStatusError as EtcdStatusError,
    EtcdUnavailable as EtcdUnavailable,
    EtcdWatchCancelled as EtcdWatchCancelled,
    EtcdWatchInterrupted as EtcdWatchInterrupted,
)

__all__ = [
    "__version__",
    "version",
    # clients and tuning
    "AsyncClient",
    "Client",
    "configure",
    # sub-APIs
    "AsyncKv",
    "Kv",
    "AsyncWatch",
    "AsyncWatchStream",
    "Watch",
    "WatchStream",
    "AsyncLease",
    "Lease",
    "AsyncKeepAliveStream",
    "KeepAliveStream",
    # kv helpers
    "prefix_range_end",
    # transaction vocabulary
    "Compare",
    "TxnOp",
    "TxnResponse",
    # data model
    "Event",
    "KeyValue",
    "PutResponse",
    "GetResponse",
    "DeleteResponse",
    "CompactionResponse",
    "LeaseGrantResponse",
    "LeaseRevokeResponse",
    "LeaseTimeToLiveResponse",
    "LeaseKeepAliveResponse",
    "ResponseHeader",
    # errors
    "RustPanic",
    "EtcdError",
    "EtcdUnavailable",
    "EtcdWatchInterrupted",
    "EtcdWatchCancelled",
    "EtcdCompacted",
    "EtcdStatusError",
    "EtcdAuthFailed",
    "EtcdRequestError",
    "EtcdLeaseExpired",
    "EtcdServerError",
    "EtcdInvalidArgument",
    "EtcdRuntimeError",
]

__version__ = version()
