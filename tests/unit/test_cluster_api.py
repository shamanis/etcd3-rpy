"""The Cluster and Maintenance sub-API surface: both clients carry the
same operations under the same names, `endpoint` is keyword-only with the
default of `None`, `member_add` takes `learner` as a keyword flag, and
`disarm_alarm` takes an optional alarm.

No test here builds a client: even a lazy `connect` starts the runtime
threads, which would break the `configure` ordering that
`test_configure.py` relies on. The identifier range and the `endpoint`
checks need an instance — the integration suite covers them against an
address nothing listens on."""

import inspect

import etcd3_rpy


def _public_names(cls: type) -> set[str]:
    return {name for name, _ in inspect.getmembers(cls) if not name.startswith("_")}


def test_member_types_expose_their_fields() -> None:
    for cls in (etcd3_rpy.Member, etcd3_rpy.Alarm, etcd3_rpy.Status, etcd3_rpy.HashKVResponse):
        assert {"__eq__", "__repr__"} <= {name for name, _ in inspect.getmembers(cls)}, cls
    assert {name for name, _ in inspect.getmembers(etcd3_rpy.Status)} >= {
        "header",
        "version",
        "db_size",
        "db_size_in_use",
        "leader",
        "raft_index",
        "raft_applied_index",
        "raft_term",
        "errors",
        "is_learner",
    }
    assert {name for name, _ in inspect.getmembers(etcd3_rpy.HashKVResponse)} >= {
        "header",
        "hash",
        "compact_revision",
    }
    assert {name for name, _ in inspect.getmembers(etcd3_rpy.Member)} >= {
        "id",
        "name",
        "peer_urls",
        "client_urls",
        "is_learner",
    }
    assert {name for name, _ in inspect.getmembers(etcd3_rpy.Alarm)} >= {"member_id", "alarm"}


def test_endpoint_is_keyword_only_with_a_default() -> None:
    for cls in (etcd3_rpy.Maintenance, etcd3_rpy.AsyncMaintenance):
        for op in ("status", "defragment", "snapshot", "hash_kv"):
            parameters = inspect.signature(getattr(cls, op)).parameters
            assert parameters["endpoint"].kind is inspect.Parameter.KEYWORD_ONLY, (cls, op)
            assert parameters["endpoint"].default is None, (cls, op)


def test_disarm_alarm_takes_an_optional_alarm() -> None:
    for cls in (etcd3_rpy.Maintenance, etcd3_rpy.AsyncMaintenance):
        parameters = inspect.signature(cls.disarm_alarm).parameters
        assert list(parameters) == ["self", "alarm"], list(parameters)
        assert parameters["alarm"].default is None


def test_member_add_takes_the_learner_flag_as_a_keyword() -> None:
    for cls in (etcd3_rpy.Cluster, etcd3_rpy.AsyncCluster):
        parameters = inspect.signature(cls.member_add).parameters
        assert list(parameters) == ["self", "peer_urls", "learner"], list(parameters)
        assert parameters["learner"].default is False


def test_hash_kv_takes_the_revision_positionally() -> None:
    for cls in (etcd3_rpy.Maintenance, etcd3_rpy.AsyncMaintenance):
        parameters = inspect.signature(cls.hash_kv).parameters
        assert list(parameters) == ["self", "revision", "endpoint"], list(parameters)
        assert parameters["revision"].kind is inspect.Parameter.POSITIONAL_OR_KEYWORD
