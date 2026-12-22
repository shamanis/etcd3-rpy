"""The KV surface of the etcd3-py layer against a live etcd."""

import pytest

from etcd3_rpy.compat import etcd3_py as etcd3
from etcd3_rpy.compat.etcd3_py import models
from etcd3_rpy.compat.etcd3_py.errors import (
    ErrCompacted,
    ErrDuplicateKey,
    ErrEmptyKey,
    ErrFutureRev,
    ErrKeyNotFound,
    ErrLeaseNotFound,
    ErrTooManyOps,
    ErrValueProvided,
)
from etcd3_rpy.compat.etcd3_py.errors.go_etcd_rpctypes_error import ErrUnknownError

pytestmark = pytest.mark.integration


@pytest.fixture(scope="module")
def client(etcd_url: str) -> etcd3.Client:
    host, port = etcd_url.split("//", 1)[1].split(":")
    return etcd3.Client(host, int(port))


def test_the_answer_shape_of_a_read(client: etcd3.Client) -> None:
    client.put("shape", "bar")
    r = client.range("shape")
    assert type(r).__name__ == "etcdserverpbRangeResponse"
    assert isinstance(r, etcd3.EtcdModel)
    assert r.kvs[0].key == b"shape"
    assert r.kvs[0].value == b"bar"
    assert r.count == 1
    assert "kvs" in r
    assert list(r) == ["header", "kvs", "count"]
    header = r.header
    assert isinstance(header.cluster_id, int)
    assert isinstance(header.member_id, int)
    assert isinstance(header.revision, int)
    assert isinstance(header.raft_term, int)


def test_the_absent_fields_of_an_empty_read(client: etcd3.Client) -> None:
    r = client.range("shape-missing")
    assert r.kvs is None
    assert r.count == 0
    assert "kvs" not in r
    assert list(r) == ["header"]
    assert "kvs" not in repr(r)


def test_the_prefix_read_sorted_descending(client: etcd3.Client) -> None:
    for name in ("so/a", "so/b", "so/c"):
        client.put(name, name)
    r = client.range(
        "so/", prefix=True, sort_order=models.RangeRequestSortOrder.DESCEND, sort_target=models.RangeRequestSortTarget.KEY
    )
    keys = [kv.key for kv in r.kvs]
    assert keys == sorted(keys, reverse=True)


def test_the_range_forms(client: etcd3.Client) -> None:
    for name in ("ra/a", "ra/b", "rb/a"):
        client.put(name, "v")
    from_key = client.range("ra/a", range_end="rb/a")
    assert {kv.key for kv in from_key.kvs} == {b"ra/a", b"ra/b"}
    beyond = client.range("ra/a", range_end="\0")
    assert {kv.key for kv in beyond.kvs} >= {b"ra/a", b"ra/b", b"rb/a"}
    everything = client.range(all=True)
    assert everything.count >= 3


def test_the_limit_and_the_count(client: etcd3.Client) -> None:
    for name in ("li/a", "li/b", "li/c"):
        client.put(name, "v")
    r = client.range("li/", prefix=True, limit=1)
    assert len(r.kvs) == 1
    assert r.more is True
    assert r.count == 3


def test_keys_only_and_count_only(client: etcd3.Client) -> None:
    client.put("ko/only", "value")
    keys = client.range("ko/", prefix=True, keys_only=True)
    assert keys.kvs[0].key == b"ko/only"
    assert keys.kvs[0].value == b""
    counted = client.range("ko/", prefix=True, count_only=True)
    assert counted.kvs is None
    assert counted.count == 1


def test_the_revision_reads(client: etcd3.Client) -> None:
    client.put("rv", "one")
    first = client.range("rv")
    revision = first.header.revision
    client.put("rv", "two")
    historical = client.range("rv", revision=revision)
    assert historical.kvs[0].value == b"one"
    current = client.range("rv", revision=0)
    assert current.kvs[0].value == b"two"


def test_a_compacted_and_a_future_revision(client: etcd3.Client) -> None:
    client.put("cp", "v")
    client.put("cp2", "v")
    boundary = client.status().header.revision
    client.compact(boundary)
    with pytest.raises(ErrCompacted):
        client.range("cp", revision=boundary - 1)
    with pytest.raises(ErrFutureRev):
        client.range("cp", revision=boundary + 1000)


def test_the_mod_revision_filter(client: etcd3.Client) -> None:
    client.put("mf/a", "early")
    old_revision = client.range("mf/a").kvs[0].mod_revision
    client.put("mf/b", "late")
    filtered = client.range("mf/", prefix=True, max_mod_revision=old_revision)
    assert [kv.key for kv in filtered.kvs] == [b"mf/a"]


def test_the_put_forms(client: etcd3.Client) -> None:
    r = client.put("pf", "bar")
    assert r.header.revision > 0
    again = client.put("pf", "bra", prev_kv=True)
    assert again.prev_kv.value == b"bar"


def test_the_value_encodings(client: etcd3.Client) -> None:
    client.put("ve/int", 42)
    assert client.range("ve/int").kvs[0].value == b"42"
    utf8_value = "\u0437\u043d\u0430\u0447\u0435\u043d\u0438\u0435"
    client.put("ve/cyr", utf8_value)
    assert client.range("ve/cyr").kvs[0].value.decode() == utf8_value
    client.put("ve/bytes", b"\x00\xff")
    assert client.range("ve/bytes").kvs[0].value == b"\x00\xff"


def test_the_put_argument_errors(client: etcd3.Client) -> None:
    with pytest.raises(ErrEmptyKey):
        client.put("", "x")
    with pytest.raises(ErrValueProvided):
        client.put("pf", "v", ignore_value=True)
    with pytest.raises(ErrKeyNotFound):
        client.put("pf-missing", "", ignore_value=True)


def test_the_delete_forms(client: etcd3.Client) -> None:
    missing = client.delete_range("pf-missing")
    assert missing.deleted == 0
    assert "deleted" not in missing
    client.put("dl/a", "1")
    client.put("dl/b", "2")
    removed = client.delete_range("dl/", prefix=True, prev_kv=True)
    assert removed.deleted == 2
    assert {kv.key for kv in removed.prev_kvs} == {b"dl/a", b"dl/b"}


def test_the_lease_of_a_key(client: etcd3.Client, etcd_url: str) -> None:
    host, port = etcd_url.split("//", 1)[1].split(":")
    lease = client.lease_grant(30)
    client.put("lk", "v", lease=lease.ID)
    assert client.range("lk").kvs[0].lease == lease.ID
    with pytest.raises(ErrLeaseNotFound):
        client.put("lk", "v", lease=99999999)
    client.lease_revoke(lease.ID)


def test_the_compaction_forms(client: etcd3.Client) -> None:
    client.put("cm", "v")
    revision = client.status().header.revision
    r = client.compact(revision)
    assert r.header.revision > 0
    client.put("cm2", "v")
    later = client.status().header.revision
    physical = client.compact(later, physical=True)
    assert physical.header.revision > 0
    with pytest.raises(ErrCompacted) as excinfo:
        client.compact(revision)
    assert excinfo.value.code == 11
    assert excinfo.value.codeText == "OutOfRange"
    with pytest.raises(ErrFutureRev):
        client.compact(revision + 1000)


def test_the_transaction_success_branch(client: etcd3.Client) -> None:
    client.put("tx", "bra")
    r = client.txn(
        [{"result": "EQUAL", "target": "VALUE", "key": "tx", "value": "bra"}],
        [{"request_put": {"key": "tx", "value": "bee"}}],
        [],
    )
    assert r.succeeded is True
    assert "succeeded" in r
    assert len(r.responses) == 1
    op = r.responses[0]
    assert op.response_put is not None
    assert "response_range" not in op  # absent messages read as empty models
    assert client.range("tx").kvs[0].value == b"bee"


def test_the_transaction_failure_branch(client: etcd3.Client) -> None:
    r = client.txn(
        [{"result": "EQUAL", "target": "VALUE", "key": "tx", "value": "nope"}],
        [{"request_put": {"key": "tx", "value": "no"}}],
        [{"request_put": {"key": "tx", "value": "yes"}}],
    )
    assert r.succeeded is False
    assert "succeeded" not in r
    assert r.responses[0].response_put is not None
    assert client.range("tx").kvs[0].value == b"yes"


def test_the_nested_transaction(client: etcd3.Client) -> None:
    r = client.txn(
        [{"result": "EQUAL", "target": "VALUE", "key": "tx", "value": "yes"}],
        [{"request_txn": {
            "compare": [{"result": "EQUAL", "target": "VALUE", "key": "tx", "value": "yes"}],
            "success": [{"request_put": {"key": "tx", "value": "nested"}}],
            "failure": [],
        }}],
        [],
    )
    inner = r.responses[0].response_txn
    assert inner is not None
    assert inner.succeeded is True
    assert client.range("tx").kvs[0].value == b"nested"


def test_the_empty_transaction(client: etcd3.Client) -> None:
    r = client.txn([], [], [])
    assert r.succeeded is True
    assert r.responses is None
    with_none = client.txn([], None, None)
    assert with_none.succeeded is True


def test_the_transaction_server_errors(client: etcd3.Client) -> None:
    with pytest.raises(ErrDuplicateKey):
        client.txn([], [{"request_put": {"key": "dup", "value": "1"}}, {"request_put": {"key": "dup", "value": "2"}}], [])
    operations = [{"request_put": {"key": "many%d" % i, "value": "v"}} for i in range(200)]
    with pytest.raises(ErrTooManyOps):
        client.txn([], operations, [])
    with pytest.raises(ErrEmptyKey):
        client.txn([], [{"request_put": {"key": "", "value": "x"}}], [])
    with pytest.raises(ErrUnknownError):
        client.txn([{"result": "EQUAL", "target": "BOGUS", "key": "tx", "value": "v"}], [], [])


def test_the_lease_compare(client: etcd3.Client) -> None:
    lease = client.lease_grant(60)
    client.put("lc", "v", lease=lease.ID)
    r = client.txn(
        [{"result": "EQUAL", "target": "LEASE", "key": "lc", "lease": lease.ID}],
        [{"request_put": {"key": "lc", "value": "kept"}}],
        [],
    )
    assert r.succeeded is True
    client.lease_revoke(lease.ID)


def test_the_txn_util_commit(client: etcd3.Client) -> None:
    client.put("tu", "seed")
    txn = client.Txn()
    r = txn.If(txn.key("tu").value == "seed").Then(txn.put("tu", "committed")).commit()
    assert r.succeeded is True
    assert client.range("tu").kvs[0].value == b"committed"


def test_the_txn_util_compare_dicts(client: etcd3.Client) -> None:
    from etcd3_rpy.compat.etcd3_py.stateful.transaction import Txn

    compare = Txn.key("tu").value == "committed"
    assert compare.to_compare() == {
        "result": "EQUAL",
        "target": "VALUE",
        "key": "tu",
        "value": "committed",
    }
    versioned = Txn.key("tu").version == 1
    assert versioned.to_compare()["target"] == "VERSION"


def test_the_txn_util_clone(client: etcd3.Client) -> None:
    txn0 = client.Txn()
    txn1 = txn0.clone()
    txn0.Then(txn0.put("clone", "in-0"))
    assert txn1._success == []
    import copy

    copied = copy.copy(txn1)
    copied.Then(copied.put("clone", "in-copy"))
    assert txn1._success == []


def test_the_txn_util_mod_revision(client: etcd3.Client) -> None:
    client.put("tm", "v")
    revision = client.range("tm").kvs[0].mod_revision
    txn = client.Txn()
    r = txn.If(txn.key("tm").mod == revision).Then(txn.put("tm", "same")).commit()
    assert r.succeeded is True
