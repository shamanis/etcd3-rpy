"""The lease object of python-etcd3, on the native lease sub-API.

The renewal and state answers carry the protobuf field names of
python-etcd3 (``ID``, ``TTL``, ``grantedTTL``), which the native
responses spell ``id``, ``ttl``, ``granted_ttl``.
"""

from typing import TYPE_CHECKING, Any

if TYPE_CHECKING:
    from etcd3_rpy.compat.python_etcd3.client import Etcd3Client

__all__ = ["Lease"]


class _LeaseKeepAlive:
    """One confirmed renewal, with the protobuf field names."""

    def __init__(self, response_id: int, ttl: int, header: Any = None) -> None:
        self._id = response_id
        self.TTL = ttl
        self.header = header

    @property
    def ID(self) -> int:
        return self._id


class _LeaseInfo:
    """The state of a lease, with the protobuf field names."""

    def __init__(
        self,
        response_id: int,
        ttl: int,
        granted_ttl: int,
        keys: list[bytes],
        header: Any = None,
    ) -> None:
        self.ID = response_id
        self.TTL = ttl
        self.grantedTTL = granted_ttl
        self.keys = keys
        self.header = header


class Lease:
    """A lease granted by etcd.

    Every key attached to this lease is deleted when the lease expires.
    A lease can be refreshed to reset its time to live.

    :ivar id: the identifier of the lease
    :ivar ttl: the time to live etcd chose, in seconds
    """

    def __init__(
        self,
        lease_id: int,
        ttl: int,
        etcd_client: "Etcd3Client | None" = None,
    ) -> None:
        self.id = lease_id
        self.ttl = ttl
        self.etcd_client = etcd_client

    def _client(self) -> "Etcd3Client":
        if self.etcd_client is None:
            raise ValueError("Lease is not attached to an etcd client")
        return self.etcd_client

    def revoke(self) -> None:
        """Revoke this lease; every key attached to it is deleted."""
        self._client().revoke_lease(self.id)

    def refresh(self) -> "list[_LeaseKeepAlive]":
        """Refresh the time to live for this lease."""
        return list(self._client().refresh_lease(self.id))

    def _get_lease_info(self) -> _LeaseInfo:
        return self._client().get_lease_info(self.id)

    @property
    def remaining_ttl(self) -> int:
        """The time to live left, in seconds; -1 for a gone lease."""
        return self._get_lease_info().TTL

    @property
    def granted_ttl(self) -> int:
        """The time to live the lease was granted with."""
        return self._get_lease_info().grantedTTL

    @property
    def keys(self) -> list[bytes]:
        """The keys attached to the lease."""
        return self._get_lease_info().keys
