"""The extra API: the version and health probes the old client had.

They read the member status instead of the gateway's ``/version`` and
``/health``: the bridge has no HTTP client, and unlike the upstream
ones these work.
"""

import warnings
from typing import Any

from ..utils import Etcd3Warning
from .base import BaseAPI

__all__ = ["ExtraAPI", "EtcdVersion"]


class EtcdVersion(object):
    """The server and cluster versions, as ``/version`` reported them."""

    def __init__(self, etcdserver: str, etcdcluster: str) -> None:
        self.etcdserver = etcdserver
        self.etcdcluster = etcdcluster

    def __repr__(self) -> str:
        return "EtcdVersion(etcdserver=%r, etcdcluster=%r)" % (self.etcdserver, self.etcdcluster)

    def __eq__(self, other: object) -> bool:
        if not isinstance(other, EtcdVersion):
            return NotImplemented
        return (self.etcdserver, self.etcdcluster) == (other.etcdserver, other.etcdcluster)

    def __ne__(self, other: object) -> bool:
        result = self.__eq__(other)
        if result is NotImplemented:
            return bool(result)
        return not result

    def __hash__(self) -> int:
        return hash((self.etcdserver, self.etcdcluster))


class ExtraAPI(BaseAPI):
    """The version and health probes of the old gateway."""

    def version(self) -> Any:
        """The server and cluster versions, as ``/version`` gave them.

        The cluster version is derived from the member's: the major and
        minor with a zero patch, like the cluster reports them.
        """

        def build(status: Any, header: Any = None) -> EtcdVersion:
            server = str(status.version)
            parts = server.split(".")
            cluster = ".".join((*parts[:2], "0")) if len(parts) >= 2 else server
            return EtcdVersion(etcdserver=server, etcdcluster=cluster)

        return self._run_decode(lambda nc: nc.maintenance.status(), build)

    def health(self) -> Any:
        """``'true'`` when the member reports no alarms, else ``'false'``."""

        def build(status: Any, header: Any = None) -> str:
            errors = list(status.errors or [])
            return "false" if errors else "true"

        return self._run_decode(lambda nc: nc.maintenance.status(), build)

