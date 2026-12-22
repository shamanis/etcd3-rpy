"""The synchronous client of the etcd3-py layer."""

from .apis import AuthAPI, ClusterAPI, ExtraAPI, KVAPI, LeaseAPI, LockAPI, MaintenanceAPI, WatchAPI
from .baseclient import BaseClient

__all__ = ["Client"]


class Client(
    BaseClient,
    KVAPI,
    LeaseAPI,
    WatchAPI,
    LockAPI,
    AuthAPI,
    MaintenanceAPI,
    ClusterAPI,
    ExtraAPI,
):
    """The old synchronous ``etcd3.Client``, on the native bridge.

    The constructor does not reach the network: without credentials
    the connection opens at the first call; with credentials it
    authenticates right away. ``timeout`` bounds each blocking call.
    """
