"""Async-first Python client for etcd with a Rust core.

>>> import etcd3_rpy
>>> etcd3_rpy.__version__
'0.0.0'
"""

from etcd3_rpy._native import (  # type: ignore[attr-defined]  # RustPanic is added from Rust
    AsyncClient as AsyncClient,
    AsyncKv as AsyncKv,
    AsyncWatch as AsyncWatch,
    AsyncWatchStream as AsyncWatchStream,
    Client as Client,
    Watch as Watch,
    WatchStream as WatchStream,
    Event as Event,
    KeyValue as KeyValue,
    Kv as Kv,
    PutResponse as PutResponse,
    ResponseHeader as ResponseHeader,
    RustPanic as RustPanic,
    configure as configure,
    version as version,
)
from etcd3_rpy.exceptions import (
    EtcdAuthFailed as EtcdAuthFailed,
    EtcdCompacted as EtcdCompacted,
    EtcdError as EtcdError,
    EtcdInvalidArgument as EtcdInvalidArgument,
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
    # data model
    "Event",
    "KeyValue",
    "PutResponse",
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
    "EtcdServerError",
    "EtcdInvalidArgument",
    "EtcdRuntimeError",
]

__version__ = version()
