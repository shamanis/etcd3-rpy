"""The cluster API: the member operations."""

from typing import Any

from .._convert import decode_member
from ..models import etcdserverpbMember
from .base import BaseAPI

__all__ = ["ClusterAPI"]


def _member_models(members: Any) -> "list[etcdserverpbMember]":
    return [etcdserverpbMember(**decode_member(member)) for member in members]


class ClusterAPI(BaseAPI):
    """The member operations of the old gateway.

    The bridge's member answers carry no header of their own, so the
    header comes from a status read made right before the call — while
    the cluster can still answer: adding a member takes its vote into
    the quorum at once, and a single-member etcd refuses any call
    after it.
    """

    def member_list(self) -> Any:
        """MemberList lists all the members of the cluster."""
        from ..models import etcdserverpbMemberListResponse

        def build(answer: Any, header: "dict[str, Any]") -> Any:
            data: "dict[str, Any]" = {"header": dict(header)}
            decoded = _member_models(answer)
            if decoded:
                data["members"] = decoded
            return etcdserverpbMemberListResponse(**data)

        return self._run_with_header(lambda nc: nc.cluster.member_list(), build)

    def member_add(self, peerURLs: Any) -> Any:
        """MemberAdd adds the given peer URLs to the cluster."""
        from ..models import etcdserverpbMemberAddResponse

        def run(nc: Any) -> Any:
            """The list before the call: after it a one-member etcd
            has lost its quorum and answers nothing."""
            before = nc.cluster.member_list()
            added = nc.cluster.member_add(list(peerURLs))
            if _is_awaitable(before):
                return _chain(before, added)
            return (before, added)

        def build(answer: Any, header: "dict[str, Any]") -> Any:
            before, added = answer
            data: "dict[str, Any]" = {"header": dict(header)}
            data["member"] = etcdserverpbMember(**decode_member(added))
            members = _member_models(before)
            members.append(data["member"])
            data["members"] = members
            return etcdserverpbMemberAddResponse(**data)

        return self._run_with_header(run, build)

    def member_update(self, ID: int, peerURLs: Any) -> Any:
        """MemberUpdate updates the peer URLs of the member."""
        from ..models import etcdserverpbMemberUpdateResponse

        def build(answer: Any, header: "dict[str, Any]") -> Any:
            data: "dict[str, Any]" = {"header": dict(header)}
            decoded = _member_models(answer)
            if decoded:
                data["members"] = decoded
            return etcdserverpbMemberUpdateResponse(**data)

        return self._run_with_header(lambda nc: nc.cluster.member_update(int(ID), list(peerURLs)), build)

    def member_remove(self, ID: int) -> Any:
        """MemberRemove removes the member from the cluster."""
        from ..models import etcdserverpbMemberRemoveResponse

        def build(answer: Any, header: "dict[str, Any]") -> Any:
            data: "dict[str, Any]" = {"header": dict(header)}
            decoded = _member_models(answer)
            if decoded:
                data["members"] = decoded
            return etcdserverpbMemberRemoveResponse(**data)

        return self._run_with_header(lambda nc: nc.cluster.member_remove(int(ID)), build)


def _is_awaitable(value: Any) -> bool:
    import inspect

    return inspect.isawaitable(value)


async def _chain(first: Any, second: Any) -> Any:
    """Await two operations in order (the async client)."""
    a = await first
    b = await second
    return (a, b)
