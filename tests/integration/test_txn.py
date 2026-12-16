"""Transactions against a real etcd: both branches, every compare target
and operation, reads that see their branch's writes, atomicity when a
branch cannot run, duplicate keys, the limits of etcd, nesting up to the
library limit, and the sync twin."""

import asyncio
import json
import threading
import urllib.request
from uuid import uuid4

import pytest

from etcd3_rpy import (
    AsyncClient,
    Client,
    Compare,
    DeleteResponse,
    EtcdInvalidArgument,
    EtcdLeaseExpired,
    EtcdRequestError,
    EtcdUnavailable,
    GetResponse,
    PutResponse,
    TxnOp,
    TxnResponse,
    prefix_range_end,
)

pytestmark = pytest.mark.integration

# A lease id etcd has never granted; the same NOT_FOUND any unknown lease.
UNKNOWN_LEASE = 123456789


def a_key() -> bytes:
    return f"txn/{uuid4().hex}".encode()


def a_prefix() -> bytes:
    return f"txn/ranged/{uuid4().hex}/".encode()


def grant_lease(etcd_url: str, ttl: int = 120) -> int:
    """Grant a lease through the etcd JSON gateway; the txn tests need
    only its identifier."""
    body = json.dumps({"TTL": ttl}).encode()
    request = urllib.request.Request(
        f"{etcd_url}/v3/lease/grant",
        data=body,
        headers={"Content-Type": "application/json"},
        method="POST",
    )
    with urllib.request.urlopen(request, timeout=10) as response:
        return int(json.loads(response.read())["ID"])


def nested_chain(depth: int, key: bytes) -> TxnOp:
    """A chain of `depth` nested transactions; every level takes its
    failure branch, and the innermost level writes the key."""
    inner = TxnOp.txn(success=[TxnOp.put(key, b"deep")])
    for _ in range(depth - 1):
        inner = TxnOp.txn(
            compare=[Compare.value(key, "EQUAL", b"never")],
            failure=[inner],
        )
    return inner


def count_nesting(answer: TxnResponse) -> int:
    """How many transaction answers are nested below the top-level one."""
    depth = 0
    nested = [op for op in answer.responses if isinstance(op, TxnResponse)]
    node: TxnResponse | None = nested[0] if nested else None
    while node is not None:
        depth += 1
        nested = [op for op in node.responses if isinstance(op, TxnResponse)]
        node = nested[0] if nested else None
    return depth


def test_success_branch_applies(etcd_url: str) -> None:
    async def scenario() -> None:
        async with await AsyncClient.connect([etcd_url]) as client:
            key = a_key()
            await client.kv.put(key, b"old")
            response = await client.kv.txn(
                compare=[Compare.value(key, "EQUAL", b"old")],
                success=[TxnOp.put(key, b"new")],
                failure=[TxnOp.put(key, b"failure")],
            )
            assert response.succeeded is True
            pair = await client.kv.get(key)
            assert pair is not None
            assert pair.value == b"new"
            assert isinstance(response.responses[0], PutResponse)

    asyncio.run(scenario())


def test_failure_branch_applies(etcd_url: str) -> None:
    async def scenario() -> None:
        async with await AsyncClient.connect([etcd_url]) as client:
            key = a_key()
            await client.kv.put(key, b"stored")
            response = await client.kv.txn(
                compare=[Compare.value(key, "EQUAL", b"changed-under-us")],
                success=[TxnOp.put(key, b"success")],
                failure=[TxnOp.put(key, b"failure")],
            )
            assert response.succeeded is False
            pair = await client.kv.get(key)
            assert pair is not None
            assert pair.value == b"failure"

    asyncio.run(scenario())


def test_no_compare_means_success(etcd_url: str) -> None:
    async def scenario() -> None:
        async with await AsyncClient.connect([etcd_url]) as client:
            key = a_key()
            response = await client.kv.txn(success=[TxnOp.put(key, b"v")])
            assert response.succeeded is True
            pair = await client.kv.get(key)
            assert pair is not None
            assert pair.value == b"v"

    asyncio.run(scenario())


def test_compares_form_a_conjunction(etcd_url: str) -> None:
    async def scenario() -> None:
        async with await AsyncClient.connect([etcd_url]) as client:
            key = a_key()
            await client.kv.put(key, b"v")
            pair = await client.kv.get(key)
            assert pair is not None
            every_true = await client.kv.txn(
                compare=[
                    Compare.value(key, "EQUAL", b"v"),
                    Compare.version(key, "EQUAL", pair.version),
                ]
            )
            assert every_true.succeeded is True
            one_false = await client.kv.txn(
                compare=[
                    Compare.value(key, "EQUAL", b"v"),
                    Compare.version(key, "EQUAL", pair.version + 1),
                ]
            )
            assert one_false.succeeded is False

    asyncio.run(scenario())


def test_empty_transaction_changes_nothing(etcd_url: str) -> None:
    async def scenario() -> None:
        async with await AsyncClient.connect([etcd_url]) as client:
            before = await client.kv.get_range(b"\x00", range_end=b"\x00", count_only=True)
            response = await client.kv.txn()
            assert response.succeeded is True
            assert response.responses == []
            after = await client.kv.get_range(b"\x00", range_end=b"\x00", count_only=True)
            assert response.header.revision == before.header.revision
            assert after.header.revision == before.header.revision

    asyncio.run(scenario())


def test_value_compare_operations(etcd_url: str) -> None:
    async def scenario() -> None:
        async with await AsyncClient.connect([etcd_url]) as client:
            key = a_key()
            await client.kv.put(key, b"b")
            for op, operand, expected in [
                ("EQUAL", b"b", True),
                ("EQUAL", b"x", False),
                ("NOT_EQUAL", b"x", True),
                ("NOT_EQUAL", b"b", False),
                ("GREATER", b"a", True),
                ("GREATER", b"b", False),
                ("LESS", b"c", True),
                ("LESS", b"b", False),
            ]:
                response = await client.kv.txn(compare=[Compare.value(key, op, operand)])
                assert response.succeeded is expected, (op, operand)

    asyncio.run(scenario())


def test_revision_compares(etcd_url: str) -> None:
    async def scenario() -> None:
        async with await AsyncClient.connect([etcd_url]) as client:
            key = a_key()
            await client.kv.put(key, b"v")
            pair = await client.kv.get(key)
            assert pair is not None
            checks = [
                (Compare.version(key, "EQUAL", pair.version), True),
                (Compare.version(key, "EQUAL", pair.version + 1), False),
                (Compare.version(key, "GREATER", 0), True),
                (Compare.version(key, "LESS", 100), True),
                (Compare.version(key, "NOT_EQUAL", pair.version), False),
                (Compare.create_revision(key, "EQUAL", pair.create_revision), True),
                (Compare.create_revision(key, "NOT_EQUAL", pair.create_revision), False),
                (Compare.mod_revision(key, "EQUAL", pair.mod_revision), True),
                (Compare.mod_revision(key, "LESS", pair.mod_revision + 1), True),
                (Compare.lease(key, "EQUAL", 0), True),
                (Compare.lease(key, "NOT_EQUAL", 0), False),
            ]
            for compare, expected in checks:
                response = await client.kv.txn(compare=[compare])
                assert response.succeeded is expected, compare

    asyncio.run(scenario())


def test_lease_compare_sees_the_attached_lease(etcd_url: str) -> None:
    async def scenario() -> None:
        async with await AsyncClient.connect([etcd_url]) as client:
            key = a_key()
            lease = grant_lease(etcd_url)
            await client.kv.put(key, b"v", lease=lease)
            for compare, expected in [
                (Compare.lease(key, "EQUAL", lease), True),
                (Compare.lease(key, "NOT_EQUAL", 0), True),
                (Compare.lease(key, "EQUAL", 0), False),
            ]:
                response = await client.kv.txn(compare=[compare])
                assert response.succeeded is expected

    asyncio.run(scenario())


def test_compare_on_a_missing_key(etcd_url: str) -> None:
    async def scenario() -> None:
        async with await AsyncClient.connect([etcd_url]) as client:
            key = a_key()
            # A value compare is false whatever the operation asks for.
            for compare, expected in [
                (Compare.value(key, "EQUAL", b""), False),
                (Compare.value(key, "NOT_EQUAL", b"x"), False),
                (Compare.value(key, "LESS", b"z"), False),
                (Compare.version(key, "EQUAL", 0), True),
                (Compare.version(key, "NOT_EQUAL", 0), False),
                (Compare.version(key, "GREATER", 0), False),
                (Compare.create_revision(key, "EQUAL", 0), True),
                (Compare.mod_revision(key, "EQUAL", 0), True),
                (Compare.lease(key, "EQUAL", 0), True),
            ]:
                response = await client.kv.txn(compare=[compare])
                assert response.succeeded is expected, compare

    asyncio.run(scenario())


def test_range_compare_covers_every_key(etcd_url: str) -> None:
    async def scenario() -> None:
        async with await AsyncClient.connect([etcd_url]) as client:
            prefix = a_prefix()
            end = prefix_range_end(prefix)
            keys = [prefix + f"{i}".encode() for i in range(3)]
            for key in keys:
                await client.kv.put(key, b"1")

            every = await client.kv.txn(
                compare=[Compare.value(keys[0], "EQUAL", b"1", range_end=end)]
            )
            assert every.succeeded is True

            await client.kv.put(keys[1], b"2")
            changed = await client.kv.txn(
                compare=[Compare.value(keys[0], "EQUAL", b"1", range_end=end)]
            )
            assert changed.succeeded is False

            versions = await client.kv.txn(
                compare=[Compare.version(keys[0], "EQUAL", 1, range_end=end)]
            )
            assert versions.succeeded is False

            # An empty range: value compares are false, numeric targets
            # compare against zero.
            missing = await client.kv.txn(
                compare=[Compare.value(prefix, "EQUAL", b"1", range_end=keys[0])]
            )
            assert missing.succeeded is False
            zero = await client.kv.txn(
                compare=[Compare.version(prefix, "EQUAL", 0, range_end=keys[0])]
            )
            assert zero.succeeded is True

            # The zero byte means all keys from the key; past the last key
            # of the store the range is empty.
            beyond = await client.kv.txn(
                compare=[Compare.version(b"\xff" * 16, "EQUAL", 0, range_end=b"\x00")]
            )
            assert beyond.succeeded is True

    asyncio.run(scenario())


def test_answers_carry_every_operation_kind_in_order(etcd_url: str) -> None:
    async def scenario() -> None:
        async with await AsyncClient.connect([etcd_url]) as client:
            key = a_key()
            other = a_key()
            await client.kv.put(key, b"old")
            await client.kv.put(other, b"gone")
            response = await client.kv.txn(
                success=[
                    TxnOp.put(key, b"new", prev_kv=True),
                    TxnOp.get(key),
                    TxnOp.delete(other, prev_kv=True),
                ]
            )
            assert response.succeeded is True
            assert len(response.responses) == 3

            put_answer = response.responses[0]
            assert isinstance(put_answer, PutResponse)
            assert put_answer.prev_kv is not None
            assert put_answer.prev_kv.value == b"old"

            get_answer = response.responses[1]
            assert isinstance(get_answer, GetResponse)
            assert get_answer.kvs[0].value == b"new"

            delete_answer = response.responses[2]
            assert isinstance(delete_answer, DeleteResponse)
            assert delete_answer.deleted == 1
            assert delete_answer.prev_kvs[0].value == b"gone"

    asyncio.run(scenario())


def test_read_options_work_inside_a_branch(etcd_url: str) -> None:
    async def scenario() -> None:
        async with await AsyncClient.connect([etcd_url]) as client:
            prefix = a_prefix()
            for i in range(3):
                await client.kv.put(prefix + f"{i}".encode(), b"v")
            response = await client.kv.txn(
                success=[
                    TxnOp.get(prefix, range_end=prefix_range_end(prefix), limit=1),
                    TxnOp.get(prefix, range_end=prefix_range_end(prefix), count_only=True),
                ]
            )
            page, counts = response.responses
            assert isinstance(page, GetResponse)
            assert len(page.kvs) == 1
            assert page.more is True
            assert page.count == 3
            assert isinstance(counts, GetResponse)
            assert counts.kvs == []
            assert counts.count == 3

    asyncio.run(scenario())


def test_reads_see_the_writes_of_their_branch(etcd_url: str) -> None:
    async def scenario() -> None:
        async with await AsyncClient.connect([etcd_url]) as client:
            key = a_key()
            await client.kv.put(key, b"old")

            after_put = await client.kv.txn(
                success=[TxnOp.put(key, b"new"), TxnOp.get(key)]
            )
            get_answer = after_put.responses[1]
            assert isinstance(get_answer, GetResponse)
            assert get_answer.kvs[0].value == b"new"

            before_put = await client.kv.txn(
                success=[TxnOp.get(key), TxnOp.put(key, b"newest")]
            )
            get_answer = before_put.responses[0]
            assert isinstance(get_answer, GetResponse)
            assert get_answer.kvs[0].value == b"new"

            after_delete = await client.kv.txn(
                success=[TxnOp.delete(key), TxnOp.get(key)]
            )
            get_answer = after_delete.responses[1]
            assert isinstance(get_answer, GetResponse)
            assert get_answer.kvs == []

    asyncio.run(scenario())


def test_compares_ignore_the_writes_of_the_transaction(etcd_url: str) -> None:
    async def scenario() -> None:
        async with await AsyncClient.connect([etcd_url]) as client:
            key = a_key()
            await client.kv.put(key, b"one")
            pair = await client.kv.get(key)
            assert pair is not None
            response = await client.kv.txn(
                compare=[Compare.version(key, "EQUAL", pair.version)],
                success=[TxnOp.put(key, b"two")],
            )
            assert response.succeeded is True
            changed = await client.kv.get(key)
            assert changed is not None
            assert changed.value == b"two"
            assert changed.version == pair.version + 1

    asyncio.run(scenario())


def test_revisioned_read_does_not_see_branch_writes(etcd_url: str) -> None:
    async def scenario() -> None:
        async with await AsyncClient.connect([etcd_url]) as client:
            key = a_key()
            await client.kv.put(key, b"first")
            pair = await client.kv.get(key)
            assert pair is not None
            created = pair.create_revision

            past = await client.kv.txn(
                success=[TxnOp.put(key, b"second"), TxnOp.get(key, revision=created)]
            )
            answer = past.responses[1]
            assert isinstance(answer, GetResponse)
            assert answer.kvs[0].value == b"first"

            current = await client.kv.get_range(b"\x00", range_end=b"\x00", count_only=True)
            pinned = await client.kv.txn(
                success=[
                    TxnOp.put(key, b"third"),
                    TxnOp.get(key, revision=current.header.revision),
                ]
            )
            answer = pinned.responses[1]
            assert isinstance(answer, GetResponse)
            # The pinned revision is the store revision before this
            # transaction: the branch's own write is invisible.
            assert answer.kvs[0].value == b"second"

            with pytest.raises(EtcdRequestError) as raised:
                await client.kv.txn(
                    success=[
                        TxnOp.put(key, b"fourth"),
                        TxnOp.get(key, revision=current.header.revision + 1000),
                    ]
                )
            assert raised.value.code == "OUT_OF_RANGE"
            changed = await client.kv.get(key)
            assert changed is not None
            assert changed.value == b"third"

    asyncio.run(scenario())


def test_a_future_revision_rejects_the_whole_transaction(etcd_url: str) -> None:
    async def scenario() -> None:
        async with await AsyncClient.connect([etcd_url]) as client:
            key = a_key()
            other = a_key()
            current = await client.kv.get_range(b"\x00", range_end=b"\x00", count_only=True)
            with pytest.raises(EtcdRequestError) as raised:
                await client.kv.txn(
                    success=[
                        TxnOp.put(key, b"v"),
                        TxnOp.get(other, revision=current.header.revision + 1000),
                    ]
                )
            assert raised.value.code == "OUT_OF_RANGE"
            assert await client.kv.get(key) is None

    asyncio.run(scenario())


def test_header_revision_tracks_the_changes(etcd_url: str) -> None:
    async def scenario() -> None:
        async with await AsyncClient.connect([etcd_url]) as client:
            key = a_key()
            current = await client.kv.get_range(b"\x00", range_end=b"\x00", count_only=True)
            before = current.header.revision

            written = await client.kv.txn(success=[TxnOp.put(key, b"v")])
            assert written.header.revision == before + 1

            read = await client.kv.txn(success=[TxnOp.get(key)])
            assert read.header.revision == before + 1

            empty = await client.kv.txn()
            assert empty.header.revision == before + 1

            nested = await client.kv.txn(
                success=[TxnOp.txn(success=[TxnOp.get(key)])]
            )
            inner = nested.responses[0]
            assert isinstance(inner, TxnResponse)
            assert inner.header.revision == 0
            assert nested.header.revision == before + 1

    asyncio.run(scenario())


def test_an_unrunnable_operation_rejects_the_whole_transaction(etcd_url: str) -> None:
    async def scenario() -> None:
        async with await AsyncClient.connect([etcd_url]) as client:
            key = a_key()
            with pytest.raises(EtcdRequestError) as raised:
                await client.kv.txn(
                    success=[
                        TxnOp.put(key, b"v"),
                        TxnOp.put(a_key(), b"", ignore_value=True),
                    ]
                )
            assert raised.value.code == "INVALID_ARGUMENT"
            assert await client.kv.get(key) is None

    asyncio.run(scenario())


def test_an_unknown_lease_rejects_the_whole_transaction(etcd_url: str) -> None:
    async def scenario() -> None:
        async with await AsyncClient.connect([etcd_url]) as client:
            key = a_key()
            with pytest.raises(EtcdLeaseExpired) as raised:
                await client.kv.txn(
                    success=[
                        TxnOp.put(key, b"v"),
                        TxnOp.put(a_key(), b"v", lease=UNKNOWN_LEASE),
                    ]
                )
            assert isinstance(raised.value, EtcdRequestError)
            assert raised.value.code == "NOT_FOUND"
            assert await client.kv.get(key) is None

    asyncio.run(scenario())


def test_a_failure_in_a_nested_transaction_rejects_everything(etcd_url: str) -> None:
    async def scenario() -> None:
        async with await AsyncClient.connect([etcd_url]) as client:
            outer = a_key()
            inner = a_key()
            with pytest.raises(EtcdRequestError):
                await client.kv.txn(
                    success=[
                        TxnOp.put(outer, b"v"),
                        TxnOp.txn(
                            success=[
                                TxnOp.put(inner, b"v"),
                                TxnOp.put(a_key(), b"", ignore_value=True),
                            ]
                        ),
                    ]
                )
            assert await client.kv.get(outer) is None
            assert await client.kv.get(inner) is None

    asyncio.run(scenario())


def test_duplicate_keys_reject_the_transaction(etcd_url: str) -> None:
    async def scenario() -> None:
        async with await AsyncClient.connect([etcd_url]) as client:
            key = a_key()
            cases = [
                [TxnOp.put(key, b"1"), TxnOp.put(key, b"2")],
                [TxnOp.put(key, b"1"), TxnOp.delete(key)],
                [TxnOp.put(key, b"1"), TxnOp.txn(success=[TxnOp.put(key, b"nested")])],
            ]
            for success in cases:
                with pytest.raises(EtcdRequestError) as raised:
                    await client.kv.txn(success=success)
                assert raised.value.code == "INVALID_ARGUMENT", success
                assert await client.kv.get(key) is None, success

            # A read next to a write is not a conflict.
            ok = await client.kv.txn(success=[TxnOp.get(key), TxnOp.put(key, b"v")])
            assert ok.succeeded is True

            # One key in both branches: only the executed branch applies.
            both = await client.kv.txn(
                compare=[Compare.value(key, "EQUAL", b"never")],
                success=[TxnOp.put(key, b"success")],
                failure=[TxnOp.put(key, b"failure")],
            )
            assert both.succeeded is False
            pair = await client.kv.get(key)
            assert pair is not None
            assert pair.value == b"failure"

    asyncio.run(scenario())


def test_too_many_operations_are_refused(etcd_url: str) -> None:
    async def scenario() -> None:
        async with await AsyncClient.connect([etcd_url]) as client:
            first = a_key()
            overflow = [TxnOp.put(f"{first}/{i}".encode(), b"v") for i in range(129)]
            with pytest.raises(EtcdRequestError) as raised:
                await client.kv.txn(success=overflow)
            assert raised.value.code == "INVALID_ARGUMENT"
            assert await client.kv.get(f"{first}/0".encode()) is None

            fits = [TxnOp.put(f"{first}/{i}".encode(), b"v") for i in range(128)]
            ok = await client.kv.txn(success=fits)
            assert ok.succeeded is True
            pair = await client.kv.get(f"{first}/127".encode())
            assert pair is not None

    asyncio.run(scenario())


def test_an_oversized_request_is_refused(etcd_url: str) -> None:
    async def scenario() -> None:
        async with await AsyncClient.connect([etcd_url]) as client:
            key = a_key()
            with pytest.raises(EtcdRequestError) as raised:
                await client.kv.txn(success=[TxnOp.put(key, b"x" * 2_000_000)])
            assert raised.value.code == "INVALID_ARGUMENT"
            assert await client.kv.get(key) is None

            # Below the request-size limit the same shape goes through.
            fits = await client.kv.txn(success=[TxnOp.put(key, b"x" * 1_400_000)])
            assert fits.succeeded is True

    asyncio.run(scenario())


def test_nesting_up_to_the_limit_and_one_past_it(etcd_url: str) -> None:
    async def scenario() -> None:
        async with await AsyncClient.connect([etcd_url]) as client:
            key = a_key()
            deepest = nested_chain(32, key)
            response = await client.kv.txn(success=[deepest])
            assert response.succeeded is True
            pair = await client.kv.get(key)
            assert pair is not None
            assert pair.value == b"deep"
            assert count_nesting(response) == 32

            # One level more is refused where the operation is built.
            with pytest.raises(EtcdInvalidArgument):
                TxnOp.txn(success=[nested_chain(32, key)])

    asyncio.run(scenario())


def test_a_nested_transaction_takes_its_own_branch(etcd_url: str) -> None:
    async def scenario() -> None:
        async with await AsyncClient.connect([etcd_url]) as client:
            key = a_key()
            response = await client.kv.txn(
                success=[
                    TxnOp.txn(
                        compare=[Compare.value(key, "EQUAL", b"never")],
                        success=[TxnOp.put(key, b"success")],
                        failure=[TxnOp.put(key, b"failure")],
                    )
                ]
            )
            inner = response.responses[0]
            assert isinstance(inner, TxnResponse)
            assert inner.succeeded is False
            pair = await client.kv.get(key)
            assert pair is not None
            assert pair.value == b"failure"

    asyncio.run(scenario())


def test_argument_checks_do_not_reach_the_network(etcd_url: str) -> None:
    async def scenario() -> None:
        # A dead endpoint: any network attempt answers EtcdUnavailable,
        # so an argument error here was found before the send.
        async with await AsyncClient.connect(["http://127.0.0.1:1"]) as client:
            for build in [
                lambda: Compare.value(b"", "EQUAL", b"v"),
                lambda: Compare.value(a_key(), "equal", b"v"),
                lambda: Compare.value(a_key(), "EQUAL", b"v", range_end=b""),
                lambda: TxnOp.put(b"", b"v"),
                lambda: TxnOp.put(a_key(), b"v", ignore_value=True),
                lambda: TxnOp.get(a_key(), prefix=True, range_end=b"zz"),
                lambda: TxnOp.delete(b""),
                lambda: TxnOp.txn(success=[TxnOp.put(b"", b"v")]),
            ]:
                with pytest.raises(EtcdInvalidArgument):
                    build()
            # A well-formed transaction still reaches for the network and
            # finds the dead endpoint.
            with pytest.raises(EtcdUnavailable):
                await client.kv.txn(success=[TxnOp.put(a_key(), b"v")])

    asyncio.run(scenario())


def test_sync_txn_matches_the_async_one(etcd_url: str) -> None:
    async def run_async() -> list[bool]:
        outcomes = []
        async with await AsyncClient.connect([etcd_url]) as client:
            for expected in (b"stored", b"changed-under-us"):
                key = a_key()
                await client.kv.put(key, b"stored")
                response = await client.kv.txn(
                    compare=[Compare.value(key, "EQUAL", expected)],
                    success=[TxnOp.put(key, b"success")],
                    failure=[TxnOp.put(key, b"failure")],
                )
                outcomes.append(response.succeeded)
        return outcomes

    expected_outcomes = asyncio.run(run_async())

    with Client.connect([etcd_url]) as client:
        outcomes = []
        for expected in (b"stored", b"changed-under-us"):
            key = a_key()
            client.kv.put(key, b"stored")
            response = client.kv.txn(
                compare=[Compare.value(key, "EQUAL", expected)],
                success=[TxnOp.put(key, b"success")],
                failure=[TxnOp.put(key, b"failure")],
            )
            outcomes.append(response.succeeded)
            answer = response.responses[0]
            assert isinstance(answer, PutResponse)
            assert answer.header.revision > 0
    assert outcomes == expected_outcomes == [True, False]


def test_sync_txn_works_under_a_busy_gil(etcd_url: str) -> None:
    key = a_key()
    with Client.connect([etcd_url]) as client:
        client.kv.put(key, b"stored")

        stop = threading.Event()
        iterations = [0]

        def busy() -> None:
            while not stop.is_set():
                iterations[0] += 1

        result: dict[str, object] = {}

        def transact() -> None:
            result["response"] = client.kv.txn(
                compare=[Compare.value(key, "EQUAL", b"stored")],
                success=[TxnOp.put(key, b"swapped")],
            )

        busy_thread = threading.Thread(target=busy)
        txn_thread = threading.Thread(target=transact)
        busy_thread.start()
        txn_thread.start()
        txn_thread.join(30)
        assert not txn_thread.is_alive(), "the sync txn did not finish"
        response = result["response"]
        assert isinstance(response, TxnResponse)
        assert response.succeeded is True
        stop.set()
        busy_thread.join(5)
        assert iterations[0] > 0

    asyncio.run(asyncio.sleep(0))
