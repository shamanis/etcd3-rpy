"""The sync and async clients expose the same methods and arguments.

The sync watch lands with the Watch change; until then `watch` is the one
known asymmetry and the test keeps everything else in lockstep.
"""

import inspect

import etcd3_rpy

KNOWN_ASYMMETRIES = {"watch"}  # sync watch arrives with the Watch change
SYNC_SURFACE = {"connect", "close", "kv", "__repr__", "__enter__", "__exit__"}
ASYNC_SURFACE = {
    "connect",
    "close",
    "kv",
    "__repr__",
    "__aiter__",
    "__aenter__",
    "__aexit__",
}


def _method_names(cls: type) -> set[str]:
    return {name for name, _ in inspect.getmembers(cls) if not name.startswith("_")}


def _dunder_names(cls: type) -> set[str]:
    return {
        name
        for name, _ in inspect.getmembers(cls)
        if name.startswith("__") and name in (SYNC_SURFACE | ASYNC_SURFACE)
    }


def test_clients_expose_the_same_common_methods() -> None:
    sync = _method_names(etcd3_rpy.Client) | _dunder_names(etcd3_rpy.Client)
    async_ = _method_names(etcd3_rpy.AsyncClient) | _dunder_names(etcd3_rpy.AsyncClient)
    assert SYNC_SURFACE <= sync, f"the sync client misses: {sorted(SYNC_SURFACE - sync)}"
    assert ASYNC_SURFACE <= async_, f"the async client misses: {sorted(ASYNC_SURFACE - async_)}"
    assert sync <= SYNC_SURFACE | KNOWN_ASYMMETRIES, sorted(sync - SYNC_SURFACE)
    assert async_ <= ASYNC_SURFACE | KNOWN_ASYMMETRIES, sorted(async_ - ASYNC_SURFACE)


def test_kv_subapis_expose_the_same_methods() -> None:
    sync = _method_names(etcd3_rpy.Kv)
    async_ = _method_names(etcd3_rpy.AsyncKv)
    assert sync == async_ == {"put", "get"}, (sync, async_)


def test_operations_have_the_same_arguments() -> None:
    for sync_cls, async_cls, op in (
        (etcd3_rpy.Kv, etcd3_rpy.AsyncKv, "put"),
        (etcd3_rpy.Kv, etcd3_rpy.AsyncKv, "get"),
    ):
        sync_params = list(inspect.signature(getattr(sync_cls, op)).parameters)
        async_params = list(inspect.signature(getattr(async_cls, op)).parameters)
        assert sync_params == async_params, (op, sync_params, async_params)


def test_client_connect_takes_endpoints() -> None:
    for cls in (etcd3_rpy.Client, etcd3_rpy.AsyncClient):
        params = list(inspect.signature(cls.connect).parameters)
        assert params == ["endpoints"], (cls, params)
