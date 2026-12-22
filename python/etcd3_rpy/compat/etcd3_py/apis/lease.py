"""The lease API: grant, revoke, time-to-live and one-shot keep-alive."""

from typing import Any

from etcd3_rpy.exceptions import EtcdLeaseExpired

from .._convert import field_dict
from .base import BaseAPI

__all__ = ["LeaseAPI"]


def _gone_ttl_model(ID: int, header: "dict[str, Any]") -> Any:
    """A gone lease as the gateway answered it: the id, a TTL of -1."""
    from ..models import etcdserverpbLeaseTimeToLiveResponse

    data = {"header": dict(header)}
    data.update(field_dict(ID=int(ID), TTL=-1))
    return etcdserverpbLeaseTimeToLiveResponse(**data)


def _gone_keepalive_model(ID: int, header: "dict[str, Any]") -> Any:
    """A gone lease on keep-alive: the id, a TTL of 0, no error."""
    from ..models import etcdserverpbLeaseKeepAliveResponse

    data = {"header": dict(header)}
    data.update(field_dict(ID=int(ID), TTL=0))
    return etcdserverpbLeaseKeepAliveResponse(**data)


class LeaseAPI(BaseAPI):
    """The lease operations of the old gateway.

    The bridge's lease answers carry no header of their own, so every
    one here carries the header of a status read made right before the
    call.
    """

    def lease_grant(self, TTL: int, ID: int = 0) -> Any:
        """LeaseGrant creates a lease which expires if not renewed."""
        from .._convert import _lease_grant_response

        return self._run_with_header(
            lambda nc: nc.lease.grant(int(TTL), lease_id=int(ID)),
            _lease_grant_response,
        )

    def lease_time_to_live(self, ID: int, keys: bool = False) -> Any:
        """LeaseTimeToLive retrieves the lease information."""
        from .._convert import _lease_ttl_response

        def build(answer: Any, header: "dict[str, Any]") -> Any:
            if answer is None:
                return _gone_ttl_model(ID, header)
            return _lease_ttl_response(answer, header)

        return self._run_with_header(lambda nc: nc.lease.time_to_live(int(ID), keys=keys), build)

    def lease_keep_alive_once(self, ID: int) -> Any:
        """KeepAliveOnce refreshes the ttl of the lease once."""

        def run(nc: Any) -> Any:
            try:
                return nc.lease.refresh(int(ID))
            except EtcdLeaseExpired:
                return _GONE

        def build(answer: Any, header: "dict[str, Any]") -> Any:
            if answer is _GONE:
                return _gone_keepalive_model(ID, header)
            from .._convert import _lease_keep_alive_response

            return _lease_keep_alive_response(answer, header)

        return self._run_with_header(run, build)

    def lease_revoke(self, ID: int) -> Any:
        """LeaseRevoke revokes the lease; its keys are deleted."""
        from .._convert import _lease_revoke_response

        return self._run_with_header(lambda nc: nc.lease.revoke(int(ID)), _lease_revoke_response)


class _Gone:
    """The marker of a keep-alive answer for a gone lease."""


_GONE = _Gone()
