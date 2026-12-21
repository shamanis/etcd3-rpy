"""The sync and async clients expose the same methods and arguments.

Both clients carry `kv` and `watch`; both KV sub-APIs take the same five
operations with the same keyword-only options, both watch sub-APIs take
the same keyword options, and both stream classes expose the revision
properties. The differences are only the awaitability and the iterator
protocol.
"""

import inspect

import etcd3_rpy

WATCH_PARAMS = [
    "key",
    "range_end",
    "prefix",
    "start_revision",
    "prev_kv",
    "no_put",
    "no_delete",
]

KV_POSITIONAL = {
    "put": ["key", "value"],
    "get": ["key"],
    "get_range": ["key"],
    "delete": ["key"],
    "compact": ["revision"],
}


def _public_names(cls: type) -> set[str]:
    return {name for name, _ in inspect.getmembers(cls) if not name.startswith("_")}


def _members(cls: type) -> set[str]:
    return {name for name, _ in inspect.getmembers(cls)}


def test_clients_expose_the_same_public_methods() -> None:
    assert _public_names(etcd3_rpy.Client) == _public_names(etcd3_rpy.AsyncClient)
    assert _public_names(etcd3_rpy.Client) == {
        "connect",
        "close",
        "kv",
        "watch",
        "lease",
        "auth",
        "cluster",
        "maintenance",
    }


def test_clients_expose_their_protocol_dunders() -> None:
    assert {"__repr__", "__enter__", "__exit__"} <= _members(etcd3_rpy.Client)
    assert {
        "__repr__",
        "__aiter__",
        "__aenter__",
        "__aexit__",
    } <= _members(etcd3_rpy.AsyncClient)


def test_watch_subapis_expose_the_same_methods() -> None:
    assert _public_names(etcd3_rpy.Watch) == _public_names(etcd3_rpy.AsyncWatch)
    assert _public_names(etcd3_rpy.Watch) == {"watch"}


LEASE_POSITIONAL = {
    "grant": ["ttl"],
    "revoke": ["id"],
    "time_to_live": ["id"],
    "leases": [],
    "refresh": ["id"],
    "keep_alive": ["id"],
}


def test_lease_subapis_expose_the_same_methods() -> None:
    assert _public_names(etcd3_rpy.Lease) == _public_names(etcd3_rpy.AsyncLease)
    assert _public_names(etcd3_rpy.Lease) == set(LEASE_POSITIONAL)


def test_lease_operations_have_the_same_arguments() -> None:
    for op in LEASE_POSITIONAL:
        sync_params = list(inspect.signature(getattr(etcd3_rpy.Lease, op)).parameters)
        async_params = list(inspect.signature(getattr(etcd3_rpy.AsyncLease, op)).parameters)
        assert sync_params == async_params, (op, sync_params, async_params)
        parameters = inspect.signature(getattr(etcd3_rpy.Lease, op)).parameters
        names = list(parameters)
        leads = LEASE_POSITIONAL[op]
        # The bound method reports `self` first.
        assert names[1 : 1 + len(leads)] == leads, (op, names)
        for name in names[1 + len(leads) :]:
            assert parameters[name].kind is inspect.Parameter.KEYWORD_ONLY, (op, name)


def test_keep_alive_streams_differ_only_in_the_protocol() -> None:
    sync = _public_names(etcd3_rpy.KeepAliveStream)
    async_ = _public_names(etcd3_rpy.AsyncKeepAliveStream)
    assert sync == {"close", "id"}
    assert async_ == {"aclose", "id"}
    # The lease property and the closing operation are the same idea under
    # the sync/async names; nothing else may differ.
    assert sync - {"close"} == async_ - {"aclose"}


def test_kv_subapis_expose_the_same_methods() -> None:
    assert _public_names(etcd3_rpy.Kv) == _public_names(etcd3_rpy.AsyncKv)
    assert _public_names(etcd3_rpy.Kv) == {
        "put",
        "get",
        "get_range",
        "delete",
        "compact",
        "txn",
    }


def test_txn_vocabulary_exposes_its_constructors() -> None:
    assert _public_names(etcd3_rpy.Compare) == {
        "value",
        "version",
        "create_revision",
        "mod_revision",
        "lease",
    }
    assert _public_names(etcd3_rpy.TxnOp) == {"put", "get", "delete", "txn"}
    for cls in (etcd3_rpy.Compare, etcd3_rpy.TxnOp, etcd3_rpy.TxnResponse):
        assert {"__eq__", "__repr__"} <= _members(cls)


def test_streams_differ_only_in_the_protocol() -> None:
    sync = _public_names(etcd3_rpy.WatchStream)
    async_ = _public_names(etcd3_rpy.AsyncWatchStream)
    assert sync == {"close", "revision", "resume_revision"}
    assert async_ == {"aclose", "revision", "resume_revision"}
    # The revision properties and the closing operation are the same idea
    # under the sync/async names; nothing else may differ.
    assert sync - {"close"} == async_ - {"aclose"}


def test_streams_expose_their_protocol_dunders() -> None:
    assert {"__iter__", "__next__", "__enter__", "__exit__"} <= _members(
        etcd3_rpy.WatchStream
    )
    assert {
        "__aiter__",
        "__anext__",
        "__aenter__",
        "__aexit__",
    } <= _members(etcd3_rpy.AsyncWatchStream)
    assert {"__iter__", "__next__", "__enter__", "__exit__"} <= _members(
        etcd3_rpy.KeepAliveStream
    )
    assert {
        "__aiter__",
        "__anext__",
        "__aenter__",
        "__aexit__",
    } <= _members(etcd3_rpy.AsyncKeepAliveStream)


CLUSTER_LEADS = {
    "member_list": [],
    "member_add": ["peer_urls"],
    "member_remove": ["member_id"],
    "member_update": ["member_id", "peer_urls"],
    "member_promote": ["member_id"],
}


def test_cluster_subapis_expose_the_same_methods() -> None:
    assert _public_names(etcd3_rpy.Cluster) == _public_names(etcd3_rpy.AsyncCluster)
    assert _public_names(etcd3_rpy.Cluster) == set(CLUSTER_LEADS)


MAINTENANCE_LEADS = {
    "status": [],
    "defragment": [],
    "snapshot": [],
    "hash_kv": ["revision"],
    "alarms": [],
    "disarm_alarm": [],
    "move_leader": ["member_id"],
}


def test_maintenance_subapis_expose_the_same_methods() -> None:
    assert _public_names(etcd3_rpy.Maintenance) == _public_names(etcd3_rpy.AsyncMaintenance)
    assert _public_names(etcd3_rpy.Maintenance) == set(MAINTENANCE_LEADS)


def test_snapshot_streams_differ_only_in_the_protocol() -> None:
    # The chunk stream has no other public surface: dropping it cancels
    # the download.
    assert {"__iter__", "__next__"} <= _members(etcd3_rpy.SnapshotStream)
    assert {"__aiter__", "__anext__"} <= _members(etcd3_rpy.AsyncSnapshotStream)


def test_operations_have_the_same_arguments() -> None:
    for sync_cls, async_cls, op in (
        (etcd3_rpy.Kv, etcd3_rpy.AsyncKv, "put"),
        (etcd3_rpy.Kv, etcd3_rpy.AsyncKv, "get"),
        (etcd3_rpy.Kv, etcd3_rpy.AsyncKv, "get_range"),
        (etcd3_rpy.Kv, etcd3_rpy.AsyncKv, "delete"),
        (etcd3_rpy.Kv, etcd3_rpy.AsyncKv, "compact"),
        (etcd3_rpy.Kv, etcd3_rpy.AsyncKv, "txn"),
        (etcd3_rpy.Watch, etcd3_rpy.AsyncWatch, "watch"),
        (etcd3_rpy.Cluster, etcd3_rpy.AsyncCluster, "member_list"),
        (etcd3_rpy.Cluster, etcd3_rpy.AsyncCluster, "member_add"),
        (etcd3_rpy.Cluster, etcd3_rpy.AsyncCluster, "member_remove"),
        (etcd3_rpy.Cluster, etcd3_rpy.AsyncCluster, "member_update"),
        (etcd3_rpy.Cluster, etcd3_rpy.AsyncCluster, "member_promote"),
        (etcd3_rpy.Maintenance, etcd3_rpy.AsyncMaintenance, "status"),
        (etcd3_rpy.Maintenance, etcd3_rpy.AsyncMaintenance, "defragment"),
        (etcd3_rpy.Maintenance, etcd3_rpy.AsyncMaintenance, "snapshot"),
        (etcd3_rpy.Maintenance, etcd3_rpy.AsyncMaintenance, "hash_kv"),
        (etcd3_rpy.Maintenance, etcd3_rpy.AsyncMaintenance, "alarms"),
        (etcd3_rpy.Maintenance, etcd3_rpy.AsyncMaintenance, "disarm_alarm"),
        (etcd3_rpy.Maintenance, etcd3_rpy.AsyncMaintenance, "move_leader"),
    ):
        sync_params = list(inspect.signature(getattr(sync_cls, op)).parameters)
        async_params = list(inspect.signature(getattr(async_cls, op)).parameters)
        assert sync_params == async_params, (op, sync_params, async_params)


def test_kv_operations_take_only_their_leads_positionally() -> None:
    for cls in (etcd3_rpy.Kv, etcd3_rpy.AsyncKv):
        for op, leads in KV_POSITIONAL.items():
            parameters = inspect.signature(getattr(cls, op)).parameters
            names = list(parameters)
            # The bound method reports `self` first.
            assert names[1 : 1 + len(leads)] == leads, (cls, op, names)
            for name in names[1 + len(leads) :]:
                assert parameters[name].kind is inspect.Parameter.KEYWORD_ONLY, (
                    cls,
                    op,
                    name,
                )


def test_watch_takes_only_the_key_positionally() -> None:
    for cls in (etcd3_rpy.Watch, etcd3_rpy.AsyncWatch):
        parameters = inspect.signature(cls.watch).parameters
        # The bound method reports `self` first.
        assert list(parameters) == ["self", *WATCH_PARAMS], (cls, list(parameters))
        for name in WATCH_PARAMS[1:]:
            assert parameters[name].kind is inspect.Parameter.KEYWORD_ONLY, name


def test_client_connect_takes_endpoints_and_optional_credentials() -> None:
    for cls in (etcd3_rpy.Client, etcd3_rpy.AsyncClient):
        parameters = inspect.signature(cls.connect).parameters
        assert list(parameters) == [
            "endpoints",
            "user",
            "password",
            "ca_cert",
            "cert",
            "key",
            "server_name",
        ], (cls, list(parameters))
        for name in (
            "user",
            "password",
            "ca_cert",
            "cert",
            "key",
            "server_name",
        ):
            assert parameters[name].kind is inspect.Parameter.KEYWORD_ONLY, (cls, name)
