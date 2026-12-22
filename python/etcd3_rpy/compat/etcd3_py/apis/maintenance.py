"""The maintenance API: status, defragment, snapshot and the alarms."""

from typing import Any, Iterator

from ..models import AlarmRequestAlarmAction, etcdserverpbAlarmType
from .base import BaseAPI

__all__ = ["MaintenanceAPI"]

AlarmRequestAlarmAction_GET = AlarmRequestAlarmAction.GET
AlarmType_NONE = etcdserverpbAlarmType.NONE


def _status_build(answer: Any, header: Any = None) -> Any:
    from .._convert import _status_response

    return _status_response(answer)


def _alarm_build(answer: Any, header: "dict[str, Any]") -> Any:
    from .._convert import _alarm_response

    return _alarm_response(list(answer), header)


class MaintenanceAPI(BaseAPI):
    """The maintenance operations of the old gateway."""

    def status(self) -> Any:
        """Status returns the status of the member."""
        return self._run_with_header(lambda nc: nc.maintenance.status(), _status_build)

    def defragment(self) -> Any:
        """Defragment defragments the backend database of the member."""
        from ..models import etcdserverpbDefragmentResponse

        def build(answer: Any, header: "dict[str, Any]") -> Any:
            return etcdserverpbDefragmentResponse(header=header)

        return self._run_with_header(lambda nc: nc.maintenance.defragment(), build)

    def snapshot(self) -> Any:
        """Snapshot streams the backend database of the member."""
        return self._snapshot()

    def _snapshot(self) -> Any:
        """The transport hook: a sync iterator here, an async one on the async client."""
        stream = self._run(lambda nc: nc.maintenance.snapshot())
        return self._snapshot_iter(stream)

    def _snapshot_iter(self, stream: Any) -> Any:
        def chunks() -> Iterator[Any]:
            from .._convert import snapshot_chunk

            for chunk in stream:
                yield snapshot_chunk(chunk)

        return chunks()

    def alarm(self, memberID: int, action: Any = AlarmRequestAlarmAction_GET, alarm: Any = AlarmType_NONE) -> Any:
        """Alarm operates on the alarms of the etcd cluster.

        Only the GET action works: the bridge has no operation to
        raise an alarm.
        """
        action_name = _enum_name(action)
        if action_name != "GET":
            raise NotImplementedError(
                "alarm activation is not provided: the bridge has no operation to raise an alarm; "
                "use alarm_get and alarm_deactivate"
            )
        return self.alarm_get(memberID, alarm)

    def alarm_get(self, memberID: int, alarm: Any = AlarmType_NONE) -> Any:
        """AlarmGet lists the alarms matching the member and the type."""

        def build(answer: Any, header: "dict[str, Any]") -> Any:
            from .._convert import _alarm_response

            alarm_name = _enum_name(alarm)
            filtered = [
                item
                for item in answer
                if (memberID in (0, item.member_id)) and alarm_name in ("NONE", item.alarm)
            ]
            return _alarm_response(filtered, header)

        return self._run_with_header(lambda nc: nc.maintenance.alarms(), build)

    def alarm_deactivate(self, memberID: int, alarm: Any = AlarmType_NONE) -> Any:
        """AlarmDeactivate disarms one raised alarm.

        The bridge disarms the exact member-and-type pair etcd raised,
        so the matching instance of the alarm list is passed back.
        """

        alarm_name = _enum_name(alarm)

        def run(nc: Any) -> Any:
            current = nc.maintenance.alarms()
            if _is_awaitable(current):

                async def chained() -> Any:
                    listings = await current
                    target = _pick_alarm(listings, memberID, alarm_name)
                    await nc.maintenance.disarm_alarm(alarm=target)
                    return await nc.maintenance.alarms()

                return chained()
            target = _pick_alarm(current, memberID, alarm_name)
            nc.maintenance.disarm_alarm(alarm=target)
            return nc.maintenance.alarms()

        return self._run_with_header(run, _alarm_build)


def _enum_name(value: Any) -> str:
    from enum import Enum

    return value.value if isinstance(value, Enum) else str(value)


def _is_awaitable(value: Any) -> bool:
    import inspect

    return inspect.isawaitable(value)


async def _chain(first: Any, second: Any) -> Any:
    """Await two operations in order (the async client)."""
    await first
    return await second


def _pick_alarm(alarms: Any, member_id: int, alarm_name: str) -> Any:
    """The alarm instance etcd raised, for the disarm call."""
    for item in alarms or []:
        if (member_id in (0, item.member_id)) and alarm_name in ("NONE", item.alarm):
            return item
    return None
