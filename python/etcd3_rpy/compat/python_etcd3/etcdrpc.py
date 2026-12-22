"""The protobuf enum numbers python-etcd3 0.12.0 exposed as ``etcdrpc``.

The layer works on plain Python objects, so this module carries only the
constant numbers a migrating program may compare against. The numbers are
the ones of the protobuf definitions bundled with python-etcd3 0.12.0.
"""


class Compare:
    """Compare results and targets of a transaction comparison."""

    EQUAL = 0
    GREATER = 1
    LESS = 2
    NOT_EQUAL = 3

    VERSION = 0
    CREATE = 1
    MOD = 2
    VALUE = 3


class RangeRequest:
    """Sort orders and sort targets of a ranged read."""

    NONE = 0
    ASCEND = 1
    DESCEND = 2

    KEY = 0
    VERSION = 1
    CREATE = 2
    MOD = 3
    VALUE = 4


class AlarmRequest:
    """The actions of the alarm RPC."""

    GET = 0
    ACTIVATE = 1
    DEACTIVATE = 2


# Alarm types, watch event types and watch filters, as module-level names
# the way ``import etcd3.etcdrpc`` exposed them.
NONE = 0
NOSPACE = 1
CORRUPT = 2

PUT = 0
DELETE = 1

NOPUT = 0
NODELETE = 1

__all__ = [
    "NONE",
    "NOSPACE",
    "CORRUPT",
    "PUT",
    "DELETE",
    "NOPUT",
    "NODELETE",
    "AlarmRequest",
    "Compare",
    "RangeRequest",
]
