"""The KV part of the python-etcd3 compatibility: the tuple reads, the
read options upstream ignored, the timing of read errors, writes and
deletes, the conditional operations and the transactions with
comparison operators — against a real etcd."""

from urllib.parse import urlsplit
from uuid import uuid4

import pytest

from etcd3_rpy import EtcdRequestError
from etcd3_rpy.compat import python_etcd3 as compat
from etcd3_rpy.compat.python_etcd3 import utils

pytestmark = pytest.mark.integration


def a_prefix() -> str:
    return f"/compat-kv/{uuid4().hex}/"


def compat_client(etcd_url: str, **kwargs):
    parsed = urlsplit(etcd_url)
    return compat.client(host=parsed.hostname, port=parsed.port, **kwargs)


def dead_client() -> "compat.Etcd3Client":
    return compat.client(host="127.0.0.1", port=1)


# -- the tuple reads ----------------------------------------------------


def test_get_returns_value_and_metadata(etcd_url: str) -> None:
    with compat_client(etcd_url) as etcd:
        key = f"{a_prefix()}single"
        etcd.put(key, "hello")
        value, metadata = etcd.get(key)
        assert value == b"hello"
        assert metadata.key == key.encode()
        assert metadata.version == 1
        assert metadata.lease_id == 0
        assert metadata.create_revision > 0
        assert metadata.mod_revision == metadata.create_revision
        assert metadata.response_header.revision >= metadata.mod_revision


def test_get_of_a_missing_key_is_none_none(etcd_url: str) -> None:
    with compat_client(etcd_url) as etcd:
        assert etcd.get(f"{a_prefix()}missing") == (None, None)


def test_get_prefix_reads_in_key_order(etcd_url: str) -> None:
    with compat_client(etcd_url) as etcd:
        prefix = a_prefix()
        etcd.put(f"{prefix}r1", "one")
        etcd.put(f"{prefix}r0", "zero")
        pairs = list(etcd.get_prefix(prefix))
        assert [key for _, metadata in pairs for key in [metadata.key]] == [
            f"{prefix}r0".encode(),
            f"{prefix}r1".encode(),
        ]
        assert [value for value, _ in pairs] == [b"zero", b"one"]


def test_get_range_is_half_open(etcd_url: str) -> None:
    with compat_client(etcd_url) as etcd:
        prefix = a_prefix()
        for suffix in ("a", "b", "c"):
            etcd.put(f"{prefix}{suffix}", suffix)
        pairs = list(etcd.get_range(f"{prefix}a", f"{prefix}c"))
        assert [metadata.key for _, metadata in pairs] == [
            f"{prefix}a".encode(),
            f"{prefix}b".encode(),
        ]


def test_get_all_covers_every_key(etcd_url: str) -> None:
    with compat_client(etcd_url) as etcd:
        prefix = a_prefix()
        keys = {f"{prefix}x", f"{prefix}y"}
        for key in keys:
            etcd.put(key, "v")
        seen = {metadata.key for _, metadata in etcd.get_all()}
        assert {key.encode() for key in keys} <= seen


def test_get_response_shapes(etcd_url: str) -> None:
    with compat_client(etcd_url) as etcd:
        prefix = a_prefix()
        etcd.put(f"{prefix}0", "a")
        etcd.put(f"{prefix}1", "b")
        response = etcd.get_prefix_response(prefix)
        assert response.count == 2
        assert [kv.key for kv in response.kvs] == [
            f"{prefix}0".encode(),
            f"{prefix}1".encode(),
        ]
        assert response.header.revision > 0
        missing = etcd.get_prefix_response(f"{a_prefix()}nothing")
        assert missing.count == 0
        assert missing.kvs == []
        assert missing.header.revision > 0


# -- the read options upstream ignored ----------------------------------


def test_sort_order_descend(etcd_url: str) -> None:
    with compat_client(etcd_url) as etcd:
        prefix = a_prefix()
        for suffix in ("a", "b", "c"):
            etcd.put(f"{prefix}{suffix}", suffix)
        pairs = list(etcd.get_prefix(prefix, sort_order="descend"))
        assert [metadata.key for _, metadata in pairs] == [
            f"{prefix}c".encode(),
            f"{prefix}b".encode(),
            f"{prefix}a".encode(),
        ]


def test_keys_only(etcd_url: str) -> None:
    with compat_client(etcd_url) as etcd:
        prefix = a_prefix()
        key = f"{prefix}only"
        etcd.put(key, "payload")
        value, metadata = next(iter(etcd.get_prefix(prefix, keys_only=True)))
        assert value == b""
        assert metadata.key == key.encode()


def test_limit_pages_and_counts(etcd_url: str) -> None:
    with compat_client(etcd_url) as etcd:
        prefix = a_prefix()
        for suffix in ("a", "b", "c"):
            etcd.put(f"{prefix}{suffix}", suffix)
        response = etcd.get_prefix_response(prefix, limit=1)
        assert len(response.kvs) == 1
        assert response.more is True
        assert response.count == 3


def test_revisioned_read(etcd_url: str) -> None:
    with compat_client(etcd_url) as etcd:
        prefix = a_prefix()
        key = f"{prefix}rev"
        etcd.put(key, "first")
        first_revision = etcd.get_response(key).header.revision
        etcd.put(key, "second")
        response = etcd.get_prefix_response(prefix, revision=first_revision)
        assert [kv.value for kv in response.kvs] == [b"first"]


@pytest.mark.parametrize(
    "kwargs",
    [{"sort_order": "sideways"}, {"sort_target": "colour"}],
)
def test_unknown_sorting_is_a_value_error(etcd_url: str, kwargs: dict) -> None:
    with compat_client(etcd_url) as etcd:
        with pytest.raises(ValueError):
            etcd.get_prefix_response(a_prefix(), **kwargs)


@pytest.mark.parametrize("kwarg", ["key", "range_end"])
def test_prefix_refuses_range_arguments(etcd_url: str, kwarg: str) -> None:
    with compat_client(etcd_url) as etcd:
        with pytest.raises(TypeError, match="Don't use key or range_end with prefix"):
            etcd.get_prefix(a_prefix(), **{kwarg: b"/other"})


def test_count_only_counts_without_values(etcd_url: str) -> None:
    with compat_client(etcd_url) as etcd:
        prefix = a_prefix()
        for suffix in ("a", "b"):
            etcd.put(f"{prefix}{suffix}", suffix)
        response = etcd.get_prefix_response(prefix, count_only=True)
        assert response.kvs == []
        assert response.count == 2


# -- the timing of read errors ------------------------------------------


def test_get_prefix_fails_at_the_call(etcd_url: str) -> None:
    etcd = dead_client()
    with pytest.raises(compat.ConnectionFailedError):
        etcd.get_prefix(a_prefix())


def test_get_range_fails_at_the_first_next(etcd_url: str) -> None:
    etcd = dead_client()
    iterator = etcd.get_range("/a", "/b")
    with pytest.raises(compat.ConnectionFailedError):
        next(iterator)


def test_dead_client_operations_fail_the_same_way(etcd_url: str) -> None:
    etcd = dead_client()
    for call in (
        lambda: etcd.get("/a"),
        lambda: etcd.put("/a", "v"),
        lambda: etcd.delete("/a"),
        lambda: etcd.status(),
    ):
        with pytest.raises(compat.ConnectionFailedError):
            call()


# -- writes and deletes -------------------------------------------------


def test_put_returns_the_previous_pair_on_request(etcd_url: str) -> None:
    with compat_client(etcd_url) as etcd:
        key = f"{a_prefix()}prev"
        fresh = etcd.put(key, "first")
        assert fresh.header.revision > 0
        assert fresh.prev_kv is None
        again = etcd.put(key, "second", prev_kv=True)
        assert again.prev_kv is not None
        assert again.prev_kv.value == b"first"


def test_delete_reports_whether_anything_was_deleted(etcd_url: str) -> None:
    with compat_client(etcd_url) as etcd:
        key = f"{a_prefix()}gone"
        etcd.put(key, "v")
        assert etcd.delete(key) is True
        assert etcd.delete(key) is False
        assert etcd.delete(f"{a_prefix()}never") is False


def test_delete_with_response(etcd_url: str) -> None:
    with compat_client(etcd_url) as etcd:
        key = f"{a_prefix()}resp"
        etcd.put(key, "v")
        response = etcd.delete(key, prev_kv=True, return_response=True)
        assert response.deleted == 1
        assert response.header.revision > 0
        assert [kv.value for kv in response.prev_kvs] == [b"v"]


def test_delete_prefix(etcd_url: str) -> None:
    with compat_client(etcd_url) as etcd:
        prefix = a_prefix()
        etcd.put(f"{prefix}a", "1")
        etcd.put(f"{prefix}b", "2")
        response = etcd.delete_prefix(prefix)
        assert response.deleted == 2
        assert etcd.delete_prefix(f"{a_prefix()}empty").deleted == 0


def test_put_with_a_lease_object_and_an_id(etcd_url: str) -> None:
    with compat_client(etcd_url) as etcd:
        lease = etcd.lease(120)
        key = f"{a_prefix()}leased"
        etcd.put(key, "v", lease=lease)
        _, metadata = etcd.get(key)
        assert metadata.lease_id == lease.id
        etcd.put(f"{key}2", "v", lease=lease.id)
        _, metadata = etcd.get(f"{key}2")
        assert metadata.lease_id == lease.id
        lease.revoke()
        assert etcd.get(key) == (None, None)


# -- conditional operations and compaction ------------------------------


def test_put_if_not_exists(etcd_url: str) -> None:
    with compat_client(etcd_url) as etcd:
        key = f"{a_prefix()}cas"
        assert etcd.put_if_not_exists(key, "first") is True
        assert etcd.put_if_not_exists(key, "second") is False
        assert etcd.get(key)[0] == b"first"


def test_replace(etcd_url: str) -> None:
    with compat_client(etcd_url) as etcd:
        key = f"{a_prefix()}replaced"
        etcd.put(key, "old")
        assert etcd.replace(key, "old", "new") is True
        assert etcd.replace(key, "old", "other") is False
        assert etcd.get(key)[0] == b"new"


def test_compact_twice_is_a_native_request_error(etcd_url: str) -> None:
    with compat_client(etcd_url) as etcd:
        key = f"{a_prefix()}compacted"
        revision = etcd.put(key, "v").header.revision
        etcd.compact(revision)
        with pytest.raises(EtcdRequestError) as caught:
            etcd.compact(revision)
        assert caught.value.code == "OUT_OF_RANGE"


# -- transactions --------------------------------------------------------


def test_transaction_success_branch(etcd_url: str) -> None:
    with compat_client(etcd_url) as etcd:
        key = f"{a_prefix()}txn"
        etcd.put(key, "doot")
        succeeded, responses = etcd.transaction(
            compare=[
                etcd.transactions.value(key) == "doot",
                etcd.transactions.version(key) > 0,
            ],
            success=[etcd.transactions.put(key, "success")],
            failure=[etcd.transactions.put(key, "failure")],
        )
        assert succeeded is True
        assert responses[0].response_put.header.revision > 0
        assert etcd.get(key)[0] == b"success"


def test_transaction_failure_branch_reads_a_missing_key(etcd_url: str) -> None:
    with compat_client(etcd_url) as etcd:
        key = f"{a_prefix()}txn-miss"
        # The key does not exist, so create == 1 is false and the failure
        # branch runs: its read of the missing key answers with no pairs.
        succeeded, responses = etcd.transaction(
            compare=[etcd.transactions.create(key) == 1],
            success=[etcd.transactions.put(key, "created")],
            failure=[etcd.transactions.get(key)],
        )
        assert succeeded is False
        assert responses[0] == []
        assert etcd.get(key) == (None, None)


def test_transaction_response_kinds(etcd_url: str) -> None:
    with compat_client(etcd_url) as etcd:
        prefix = a_prefix()
        put_key, get_key, delete_key = (
            f"{prefix}put",
            f"{prefix}get",
            f"{prefix}delete",
        )
        etcd.put(get_key, "read me")
        etcd.put(delete_key, "delete me")
        _, responses = etcd.transaction(
            compare=[],
            success=[
                etcd.transactions.put(put_key, "written"),
                etcd.transactions.get(get_key),
                etcd.transactions.delete(delete_key),
                etcd.transactions.txn(
                    compare=[],
                    success=[etcd.transactions.put(f"{prefix}nested", "in")],
                    failure=[],
                ),
            ],
        )
        assert responses[0].response_put.header.revision > 0
        assert [(value, metadata.key) for value, metadata in responses[1]] == [
            (b"read me", get_key.encode())
        ]
        assert responses[2].response_delete_range.deleted == 1
        assert responses[3].response_txn.succeeded is True
        assert etcd.get(f"{prefix}nested")[0] == b"in"


def test_nested_transaction_writes_both_keys(etcd_url: str) -> None:
    with compat_client(etcd_url) as etcd:
        prefix = a_prefix()
        _, _ = etcd.transaction(
            compare=[],
            success=[
                etcd.transactions.txn(
                    compare=[etcd.transactions.version(f"{prefix}n") == 0],
                    success=[etcd.transactions.put(f"{prefix}n", "one")],
                    failure=[],
                ),
                etcd.transactions.put(f"{prefix}m", "two"),
            ],
        )
        assert etcd.get(f"{prefix}n")[0] == b"one"
        assert etcd.get(f"{prefix}m")[0] == b"two"


def test_empty_transaction_succeeds_with_no_responses(etcd_url: str) -> None:
    with compat_client(etcd_url) as etcd:
        assert etcd.transaction(compare=[], success=[], failure=[]) == (True, [])
        # The None branches mean "no operations", unlike the TypeError of
        # python-etcd3.
        assert etcd.transaction(compare=[]) == (True, [])


def test_transaction_repeating_a_key_is_a_request_error(etcd_url: str) -> None:
    with compat_client(etcd_url) as etcd:
        key = f"{a_prefix()}twice"
        with pytest.raises(EtcdRequestError) as caught:
            etcd.transaction(
                compare=[],
                success=[
                    etcd.transactions.put(key, "one"),
                    etcd.transactions.delete(key),
                ],
            )
        assert caught.value.code == "INVALID_ARGUMENT"


def test_transaction_with_an_unknown_operation(etcd_url: str) -> None:
    with compat_client(etcd_url) as etcd:
        with pytest.raises(Exception, match="^Unknown request class"):
            etcd.transaction(compare=[], success=["nope"])


def test_range_comparison_covers_every_key(etcd_url: str) -> None:
    with compat_client(etcd_url) as etcd:
        prefix = a_prefix()
        etcd.put(f"{prefix}1", "one")
        etcd.put(f"{prefix}2", "two")
        range_end = utils.increment_last_byte(prefix.encode())
        succeeded, _ = etcd.transaction(
            compare=[etcd.transactions.value(prefix, range_end=range_end) != "none"],
            success=[etcd.transactions.put(f"{prefix}hit", "yes")],
            failure=[],
        )
        assert succeeded is True
        assert etcd.get(f"{prefix}hit")[0] == b"yes"


# -- the client lifetime -------------------------------------------------


def test_lazy_connect_fails_on_the_first_operation(etcd_url: str) -> None:
    # Creating a client talks to nothing; the first operation does.
    etcd = dead_client()
    assert etcd.uses_secure_channel is False
    with pytest.raises(compat.ConnectionFailedError):
        etcd.get("/anything")


def test_str_encodes_and_other_types_are_refused(etcd_url: str) -> None:
    with compat_client(etcd_url) as etcd:
        key = f"{a_prefix()}typed"
        etcd.put(key, "value")
        assert etcd.get(key)[0] == b"value"
        with pytest.raises(TypeError):
            etcd.put(key, 42)  # type: ignore[arg-type]
        with pytest.raises(TypeError):
            etcd.get(7)  # type: ignore[arg-type]
