"""The watch part of the python-etcd3 compatibility: the iterator forms
with their event fields and revision grouping, the one-shot form with
its timeout, the callback form with its cancellation and error
delivery, compaction and connection breaks — against a real etcd."""

import threading
from queue import Queue
from urllib.parse import urlsplit
from uuid import uuid4

import pytest

from etcd3_rpy import EtcdRuntimeError
from etcd3_rpy.compat import python_etcd3 as compat
from etcd3_rpy.compat.python_etcd3 import etcdrpc

pytestmark = pytest.mark.integration


def a_prefix() -> str:
    return f"/compat-watch/{uuid4().hex}/"


def compat_client(etcd_url: str, **kwargs):
    parsed = urlsplit(etcd_url)
    return compat.client(host=parsed.hostname, port=parsed.port, **kwargs)


def pull(iterator, timeout: float = 10.0):
    """One step of a watch iterator, bounded in time so a regression
    fails instead of hanging."""
    box: Queue = Queue()

    def run() -> None:
        try:
            box.put(("item", next(iterator)))
        except StopIteration:
            box.put(("stop", None))
        except Exception as exc:  # noqa: BLE001 - relayed to the test
            box.put(("error", exc))

    worker = threading.Thread(target=run, daemon=True)
    worker.start()
    worker.join(timeout)
    assert not worker.is_alive(), "the watch iterator did not answer in time"
    return box.get()


def wait_for(condition, timeout: float = 5.0) -> None:
    import time

    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        if condition():
            return
        time.sleep(0.02)
    assert False, "the condition did not hold in time"


# -- the iterator forms --------------------------------------------------


def test_put_event_carries_the_fields(etcd_url: str) -> None:
    with compat_client(etcd_url) as etcd:
        key = f"{a_prefix()}put"
        events, cancel = etcd.watch(key)
        try:
            revision = etcd.put(key, "hello").header.revision
            kind, event = pull(events)
            assert kind == "item"
            assert isinstance(event, compat.PutEvent)
            assert event.key == key.encode()
            assert event.value == b"hello"
            assert event.version == 1
            assert event.create_revision == revision
            assert event.mod_revision == revision
            assert event.lease == 0
        finally:
            cancel()


def test_delete_event_carries_zeroes(etcd_url: str) -> None:
    with compat_client(etcd_url) as etcd:
        key = f"{a_prefix()}delete"
        etcd.put(key, "doomed")
        events, cancel = etcd.watch(key)
        try:
            etcd.delete(key)
            kind, event = pull(events)
            assert kind == "item"
            assert isinstance(event, compat.DeleteEvent)
            assert event.key == key.encode()
            assert event.value == b""
            assert event.version == 0
        finally:
            cancel()


def test_previous_values_with_and_without_prev_kv(etcd_url: str) -> None:
    key = f"{a_prefix()}prev"
    with compat_client(etcd_url) as etcd:
        etcd.put(key, "first")
        events, cancel = etcd.watch(key, prev_kv=True)
        try:
            etcd.put(key, "second")
            _, event = pull(events)
            assert event.value == b"second"
            assert event.prev_value == b"first"
            assert event.prev_version == 1
            # The key was created by the previous write, so its previous
            # modification is the creation itself.
            assert event.prev_mod_revision == event.create_revision
        finally:
            cancel()
    with compat_client(etcd_url) as etcd:
        events, cancel = etcd.watch(key)
        try:
            etcd.put(key, "third")
            _, event = pull(events)
            assert event.value == b"third"
            assert event.prev_value == b""
            assert event.prev_version == 0
        finally:
            cancel()


def test_watch_response_groups_one_revision(etcd_url: str) -> None:
    with compat_client(etcd_url) as etcd:
        prefix = a_prefix()
        responses, cancel = etcd.watch_prefix_response(prefix)
        try:
            _, responses_of_txn = etcd.transaction(
                compare=[],
                success=[
                    etcd.transactions.put(f"{prefix}a", "one"),
                    etcd.transactions.put(f"{prefix}b", "two"),
                ],
            )
            revision = responses_of_txn[0].response_put.header.revision
            kind, response = pull(responses)
            assert kind == "item"
            assert response.header.revision == revision
            assert len(response.events) == 2
            assert [event.key for event in response.events] == [
                f"{prefix}a".encode(),
                f"{prefix}b".encode(),
            ]
        finally:
            cancel()


def test_watch_prefix_sees_both_keys(etcd_url: str) -> None:
    with compat_client(etcd_url) as etcd:
        prefix = a_prefix()
        events, cancel = etcd.watch_prefix(prefix)
        try:
            etcd.put(f"{prefix}x", "1")
            _, first = pull(events)
            etcd.put(f"{prefix}y", "2")
            _, second = pull(events)
            assert (first.key, second.key) == (
                f"{prefix}x".encode(),
                f"{prefix}y".encode(),
            )
        finally:
            cancel()


def test_cancel_ends_the_iterator_and_repeats_safely(etcd_url: str) -> None:
    with compat_client(etcd_url) as etcd:
        key = f"{a_prefix()}cancel"
        events, cancel = etcd.watch(key)
        cancel()
        cancel()  # a repeated cancel does nothing
        assert pull(events, timeout=5)[0] == "stop"


def test_filters_deliver_only_the_other_kind(etcd_url: str) -> None:
    with compat_client(etcd_url) as etcd:
        key = f"{a_prefix()}filtered"
        events, cancel = etcd.watch(key, filters=[etcdrpc.NOPUT])
        try:
            etcd.put(key, "hidden")
            etcd.delete(key)
            _, event = pull(events)
            assert isinstance(event, compat.DeleteEvent)
        finally:
            cancel()


def test_progress_notify_is_accepted(etcd_url: str) -> None:
    with compat_client(etcd_url) as etcd:
        key = f"{a_prefix()}progress"
        events, cancel = etcd.watch(key, progress_notify=True)
        try:
            etcd.put(key, "v")
            _, event = pull(events)
            assert event.value == b"v"
        finally:
            cancel()


def test_compacted_history_raises_on_the_first_read(etcd_url: str) -> None:
    with compat_client(etcd_url) as etcd:
        prefix = a_prefix()
        first = etcd.put(f"{prefix}old", "1").header.revision
        etcd.put(f"{prefix}new", "2")
        etcd.compact(first)
        # The boundary itself is kept; a start below it is compacted.
        events, cancel = etcd.watch(f"{prefix}x", start_revision=first - 1)
        try:
            kind, outcome = pull(events)
            assert kind == "error"
            assert isinstance(outcome, compat.RevisionCompactedError)
            assert outcome.compacted_revision == first
        finally:
            cancel()


def _stop(container, timeout: float = 5.0) -> None:
    """Stop a testcontainers etcd through the engine, with a timeout."""
    import docker as docker_sdk

    identifier = getattr(container, "_id", None)
    if identifier is None:
        identifier = container.get_wrapped_container().id
    docker_sdk.from_env().containers.get(identifier).stop(timeout=int(timeout))


def test_a_connection_break_raises_connection_failed(own_etcd_url) -> None:
    container, url = own_etcd_url
    parsed = urlsplit(url)
    etcd = compat.client(host=parsed.hostname, port=parsed.port)
    try:
        events, cancel = etcd.watch(f"{a_prefix()}break")
        _stop(container)
        kind, outcome = pull(events, timeout=30)
        assert kind == "error"
        assert isinstance(outcome, compat.ConnectionFailedError)
        cancel()
    finally:
        try:
            container.remove(force=True)
        except Exception:
            pass


# -- the one-shot forms --------------------------------------------------


def test_watch_once_reads_the_backlog(etcd_url: str) -> None:
    with compat_client(etcd_url) as etcd:
        key = f"{a_prefix()}once"
        revision = etcd.put(key, "past").header.revision
        event = etcd.watch_once(key, start_revision=revision)
        assert isinstance(event, compat.PutEvent)
        assert event.value == b"past"


def test_watch_once_times_out(etcd_url: str) -> None:
    import time

    with compat_client(etcd_url) as etcd:
        started = time.monotonic()
        with pytest.raises(compat.WatchTimedOut):
            etcd.watch_once(f"{a_prefix()}quiet", timeout=1)
        elapsed = time.monotonic() - started
        assert 0.8 < elapsed < 5


def test_watch_once_with_a_zero_timeout_times_out_at_once(etcd_url: str) -> None:
    import time

    with compat_client(etcd_url) as etcd:
        started = time.monotonic()
        with pytest.raises(compat.WatchTimedOut):
            etcd.watch_once(f"{a_prefix()}zero", timeout=0)
        assert time.monotonic() - started < 1


def test_watch_once_on_compacted_history(etcd_url: str) -> None:
    with compat_client(etcd_url) as etcd:
        prefix = a_prefix()
        first = etcd.put(f"{prefix}old", "1").header.revision
        etcd.put(f"{prefix}new", "2")
        etcd.compact(first)
        with pytest.raises(compat.RevisionCompactedError) as caught:
            etcd.watch_once_response(f"{prefix}x", start_revision=first - 1)
        assert caught.value.compacted_revision == first


def test_watch_once_response_groups_one_revision(etcd_url: str) -> None:
    with compat_client(etcd_url) as etcd:
        prefix = a_prefix()
        etcd.put(f"{prefix}pre", "warm")
        warm = etcd.get_response(f"{prefix}pre").header.revision
        _, responses_of_txn = etcd.transaction(
            compare=[],
            success=[
                etcd.transactions.put(f"{prefix}a", "one"),
                etcd.transactions.put(f"{prefix}b", "two"),
            ],
        )
        revision = responses_of_txn[0].response_put.header.revision
        response = etcd.watch_prefix_once_response(prefix, start_revision=warm + 1)
        assert response.header.revision == revision
        assert len(response.events) == 2


# -- the callback form ---------------------------------------------------


def test_callback_receives_every_change(etcd_url: str) -> None:
    with compat_client(etcd_url) as etcd:
        key = f"{a_prefix()}callback"
        delivered: Queue = Queue()

        def callback(response) -> None:
            delivered.put(response)

        watch_id = etcd.add_watch_callback(key, callback)
        try:
            etcd.put(key, "one")
            etcd.put(key, "two")
            first = delivered.get(timeout=5)
            second = delivered.get(timeout=5)
            assert [len(r.events) for r in (first, second)] == [1, 1]
            assert first.events[0].value == b"one"
            assert second.events[0].value == b"two"
        finally:
            etcd.cancel_watch(watch_id)


def test_cancel_watch_stops_the_delivery(etcd_url: str) -> None:
    with compat_client(etcd_url) as etcd:
        key = f"{a_prefix()}cancelled"
        delivered: Queue = Queue()
        watch_id = etcd.add_watch_callback(key, delivered.put)
        etcd.cancel_watch(watch_id)
        etcd.put(key, "after")
        wait_for(lambda: not etcd._watches, timeout=2)
        with pytest.raises(Exception):
            delivered.get(timeout=0.5)
        assert delivered.empty()


def test_unknown_watch_id_is_not_an_error(etcd_url: str) -> None:
    with compat_client(etcd_url) as etcd:
        etcd.cancel_watch(9999)


def test_an_error_in_the_callback_does_not_stop_delivery(
    etcd_url: str, caplog
) -> None:
    with compat_client(etcd_url) as etcd:
        key = f"{a_prefix()}broken"
        delivered: Queue = Queue()
        calls: list = []

        def broken(response) -> None:
            calls.append(response)
            if len(calls) == 1:
                raise RuntimeError("callback boom")
            delivered.put(response)

        watch_id = etcd.add_watch_callback(key, broken)
        try:
            with caplog.at_level("ERROR", logger="etcd3_rpy.compat.python_etcd3"):
                etcd.put(key, "one")
                etcd.put(key, "two")
                second = delivered.get(timeout=5)
                assert isinstance(second, compat.WatchResponse)
            assert any(
                "Watch callback failed" in record.getMessage()
                for record in caplog.records
            )
        finally:
            etcd.cancel_watch(watch_id)


def test_compaction_reaches_the_callback(etcd_url: str) -> None:
    with compat_client(etcd_url) as etcd:
        prefix = a_prefix()
        first = etcd.put(f"{prefix}old", "1").header.revision
        etcd.put(f"{prefix}new", "2")
        etcd.compact(first)
        delivered: Queue = Queue()
        watch_id = etcd.add_watch_callback(
            f"{prefix}x", delivered.put, start_revision=first - 1
        )
        try:
            outcome = delivered.get(timeout=5)
            assert isinstance(outcome, compat.RevisionCompactedError)
            assert outcome.compacted_revision == first
            # After the error the watch is over: nothing else arrives.
            with pytest.raises(Exception):
                delivered.get(timeout=0.5)
        finally:
            etcd.cancel_watch(watch_id)


def test_a_connection_break_reaches_the_callback(own_etcd_url) -> None:
    container, url = own_etcd_url
    parsed = urlsplit(url)
    etcd = compat.client(host=parsed.hostname, port=parsed.port)
    try:
        delivered: Queue = Queue()
        etcd.add_watch_callback(f"{a_prefix()}break", delivered.put)
        _stop(container)
        outcome = delivered.get(timeout=30)
        assert isinstance(outcome, compat.ConnectionFailedError)
    finally:
        try:
            container.remove(force=True)
        except Exception:
            pass


def test_three_watches_on_one_client(etcd_url: str) -> None:
    with compat_client(etcd_url) as etcd:
        prefix = a_prefix()
        queues = {name: Queue() for name in ("a", "b", "c")}
        ids = {
            name: etcd.add_watch_callback(f"{prefix}{name}", queue.put)
            for name, queue in queues.items()
        }
        try:
            for name, queue in queues.items():
                etcd.put(f"{prefix}{name}", name)
            for name, queue in queues.items():
                response = queue.get(timeout=5)
                assert response.events[0].key == f"{prefix}{name}".encode()
            etcd.cancel_watch(ids["b"])
            etcd.put(f"{prefix}b", "hidden")
            etcd.put(f"{prefix}a", "still")
            assert queues["a"].get(timeout=5).events[0].value == b"still"
            with pytest.raises(Exception):
                queues["b"].get(timeout=0.5)
        finally:
            for watch_id in ids.values():
                etcd.cancel_watch(watch_id)


# -- the closed client ---------------------------------------------------


def test_watch_after_close_raises_without_hanging(etcd_url: str) -> None:
    etcd = compat_client(etcd_url)
    etcd.close()
    outcome: Queue = Queue()

    def create() -> None:
        try:
            etcd.watch("/compat-watch/closed")
        except Exception as exc:  # noqa: BLE001 - asserted below
            outcome.put(exc)

    worker = threading.Thread(target=create, daemon=True)
    worker.start()
    worker.join(5)
    assert not worker.is_alive(), "watch creation after close hung"
    assert isinstance(outcome.get(timeout=1), EtcdRuntimeError)
