"""The member object of python-etcd3, on the native cluster sub-API."""

from collections.abc import Iterator
from typing import TYPE_CHECKING, Any

if TYPE_CHECKING:
    from etcd3_rpy.compat.python_etcd3.client import Alarm, Etcd3Client

__all__ = ["Member"]


class Member:
    """A member of the etcd cluster.

    :ivar id: ID of the member
    :ivar name: human-readable name of the member
    :ivar peer_urls: URLs the member exposes to the cluster for
        communication
    :ivar client_urls: URLs the member exposes to clients for
        communication
    """

    def __init__(
        self,
        id: int,
        name: str,
        peer_urls: list[str],
        client_urls: list[str],
        etcd_client: "Etcd3Client | None" = None,
    ) -> None:
        self.id = id
        self.name = name
        self.peer_urls = peer_urls
        self.client_urls = client_urls
        self._etcd_client = etcd_client

    def __str__(self) -> str:
        return (
            "Member {id}: peer urls: {peer_urls}, client "
            "urls: {client_urls}".format(
                id=self.id,
                peer_urls=self.peer_urls,
                client_urls=self.client_urls,
            )
        )

    def _client(self) -> "Etcd3Client":
        if self._etcd_client is None:
            raise ValueError("Member is not attached to an etcd client")
        return self._etcd_client

    def remove(self) -> None:
        """Remove this member from the cluster."""
        self._client().remove_member(self.id)

    def update(self, peer_urls: list[str]) -> None:
        """Update the configuration of this member.

        :param peer_urls: new list of peer urls the member will use to
            communicate with the cluster
        """
        self._client().update_member(self.id, peer_urls)

    @property
    def active_alarms(self) -> "Iterator[Alarm]":
        """The active alarms of the member."""
        return self._client().list_alarms(member_id=self.id)
