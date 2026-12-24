"""The watch stream and the Watcher of the etcd3-py layer."""

import threading
import time
from typing import Any, Iterator

import pytest

from etcd3_rpy.compat import etcd3_py as etcd3
from etcd3_rpy.compat.etcd3_py.errors import ConnectionFailedError, ConnectionTimeoutError
from etcd3_rpy.compat.etcd3_py.errors.errors import Etcd3WatchCanceled

pytestmark = pytest.mark.integration


@pytest.fixture(scope="module")
def client(etcd_url: str) -> etcd3.Client:
    host, port = etcd_url.split("//", 1)[1].split(":")
    return etcd3.Client(host, int(port))


def _next_n(stream: Any, count: int) -> "list[Any]":
    return [next(stream) for _ in range(count)]


def test_the_created_confirmation(client: etcd3.Client) -> None:
    stream = client.watch_create(key="wc-a")
    with stream:
        first = next(stream)
        assert first.created is True
        assert first.events is None
        assert first.watch_id == 0
        assert first.header.revision > 0


def test_the_put_and_delete_events(client: etcd3.Client) -> None:
    client.put("wc-b", "v1")
    stream = client.watch_create(key="wc-b")
    with stream:
        next(stream)  # created
        client.put("wc-b", "v2")
        put_response = next(stream)
        event = put_response.events[0]
        assert event.kv.value == b"v2"
        assert put_response.header.revision == event.kv.mod_revision
        assert event.type in ("", models_put_type())
        client.delete_range("wc-b")
        delete_response = next(stream)
        assert delete_response.events[0].type == etcd3.EventType.DELETE


def models_put_type() -> Any:
    # PUT is the zero enum: the old decode read it as the empty string
    return ""


def test_one_revision_one_response(client: etcd3.Client) -> None:
    stream = client.watch_create(key="wc-c/", prefix=True)
    with stream:
        next(stream)
        client.txn(
            [],
            [
                {"request_put": {"key": "wc-c/a", "value": "1"}},
                {"request_put": {"key": "wc-c/b", "value": "2"}},
            ],
            [],
        )
        response = next(stream)
        assert len(response.events) == 2
        assert response.header.revision == response.events[0].kv.mod_revision


def test_the_filters_and_the_previous_value(client: etcd3.Client) -> None:
    client.put("wc-d", "initial")
    deletes = client.watch_create(key="wc-d", no_put=True)
    with deletes:
        next(deletes)
        client.put("wc-d", "changed")
        client.delete_range("wc-d")
        response = next(deletes)
        assert response.events[0].type == etcd3.EventType.DELETE
    client.put("wc-e", "second")
    previous = client.watch_create(key="wc-e", prev_kv=True)
    with previous:
        next(previous)
        client.put("wc-e", "third")
        response = next(previous)
        assert response.events[0].prev_kv.value == b"second"


def test_the_backlog_from_a_start_revision(client: etcd3.Client) -> None:
    client.put("wc-f", "old")
    start = client.range("wc-f").kvs[0].mod_revision
    client.put("wc-f", "new")
    stream = client.watch_create(key="wc-f", start_revision=start)
    with stream:
        next(stream)
        response = next(stream)
        assert response.events[0].kv.value == b"old"
        newer = next(stream)
        assert newer.events[0].kv.value == b"new"


def test_the_compaction_cancellation(client: etcd3.Client) -> None:
    client.put("wc-g", "v")
    boundary = client.status().header.revision
    client.put("wc-g2", "v")
    client.compact(boundary)
    stream = client.watch_create(key="wc-g", start_revision=boundary - 1)
    with stream:
        first = next(stream)
        assert first.created is True
        cancel = next(stream)
        assert cancel.canceled is True
        assert cancel.compact_revision == boundary
        with pytest.raises(ConnectionFailedError):
            next(stream)


def test_the_read_timeout_keeps_the_stream(client: etcd3.Client) -> None:
    stream = client.watch_create(key="wc-h", timeout=0.5)
    with stream:
        next(stream)  # created
        started = time.monotonic()
        with pytest.raises(ConnectionTimeoutError):
            next(stream)
        assert time.monotonic() - started == pytest.approx(0.5, abs=0.4)
        client.put("wc-h", "after")
        response = next(stream)
        assert response.events[0].kv.value == b"after"


def test_the_watcher_callbacks_with_filters(client: etcd3.Client) -> None:
    seen: "dict[str, list[Any]]" = {"regex": [], "delete": [], "predicate": [], "all": []}
    watcher = client.Watcher(key="wf-", prefix=True)
    watcher.onEvent("wf-regex.*", lambda e: seen["regex"].append(e))
    watcher.onEvent(etcd3.EventType.DELETE, lambda e: seen["delete"].append(e))
    watcher.onEvent(lambda e: e.value == b"special", lambda e: seen["predicate"].append(e))
    watcher.onEvent(lambda e: seen["all"].append(e))
    watcher.runDaemon()
    time.sleep(0.4)
    client.put("wf-regex/a", "special")
    client.put("wf-other", "plain")
    client.put("wf-regex/b", "plain")
    client.delete_range("wf-regex/a")
    time.sleep(0.6)
    watcher.stop()
    # the regex matches the puts and the delete of the same key
    assert sorted(e.key for e in seen["regex"]) == [b"wf-regex/a", b"wf-regex/a", b"wf-regex/b"]
    assert [e.key for e in seen["delete"]] == [b"wf-regex/a"]
    assert [e.key for e in seen["predicate"]] == [b"wf-regex/a"]
    assert len(seen["all"]) == 4


def test_the_watcher_events_and_their_fields(client: etcd3.Client) -> None:
    seen: "list[Any]" = []
    watcher = client.Watcher(key="wf-field")
    watcher.onEvent(lambda e: seen.append(e))
    watcher.runDaemon()
    time.sleep(0.4)
    client.put("wf-field", "value")
    time.sleep(0.6)
    watcher.stop()
    event = seen[0]
    assert event.key == b"wf-field"
    assert event.value == b"value"
    assert event.type == etcd3.EventType.PUT
    assert event.header.revision == event.mod_revision
    assert "<WatchEvent" in repr(event)


def test_the_watch_once_and_its_timeout(client: etcd3.Client) -> None:
    def put_later() -> None:
        time.sleep(0.3)
        client.put("wf-once", "x")

    worker = threading.Thread(target=put_later, daemon=True)
    worker.start()
    watcher = client.Watcher(key="wf-once")
    event = watcher.watch_once(timeout=5)
    assert event is not None
    assert event.value == b"x"
    assert event.type == etcd3.EventType.PUT
    empty = client.Watcher(key="wf-once-empty")
    started = time.monotonic()
    assert empty.watch_once(timeout=1) is None
    assert time.monotonic() - started == pytest.approx(1.0, abs=0.5)


def test_the_watcher_run_errors(client: etcd3.Client) -> None:
    watcher = client.Watcher(key="wf-err")
    with pytest.raises(TypeError) as excinfo:
        watcher.runDaemon()
    assert "haven't watch on any event yet" in str(excinfo.value)
    watcher.onEvent(lambda e: None)
    watcher.runDaemon()
    time.sleep(0.2)
    with pytest.raises(RuntimeError):
        watcher.runDaemon()
    watcher.stop()


def test_the_watcher_iteration_form(client: etcd3.Client) -> None:
    watcher = client.Watcher(key="wf-iter")
    seen: "list[Any]" = []

    def consume() -> None:
        with watcher:
            for event in watcher:
                seen.append(event)
                if len(seen) == 2:
                    return

    worker = threading.Thread(target=consume, daemon=True)
    worker.start()
    time.sleep(0.4)
    client.put("wf-iter", "1")
    client.put("wf-iter", "2")
    worker.join(timeout=10)
    assert [e.value for e in seen] == [b"1", b"2"]
    assert watcher.watching is False


def test_the_watcher_unevent(client: etcd3.Client) -> None:
    seen: "list[Any]" = []
    watcher = client.Watcher(key="wf-un/", prefix=True)
    callback = lambda e: seen.append(e)  # noqa: E731
    watcher.onEvent("wf-un/filtered.*", callback)
    watcher.onEvent(callback)
    watcher.runDaemon()
    time.sleep(0.4)
    client.put("wf-un/filtered/a", "x")
    time.sleep(0.4)
    watcher.unEvent(filter="wf-un/filtered.*")
    client.put("wf-un/filtered/b", "y")
    time.sleep(0.4)
    watcher.unEvent(cb=callback)
    client.put("wf-un/filtered/c", "z")
    time.sleep(0.4)
    watcher.stop()
    # a arrives twice: once through the regex callback, once through
    # the catch-all one; b only through the catch-all one
    assert [e.key for e in seen] == [b"wf-un/filtered/a", b"wf-un/filtered/a", b"wf-un/filtered/b"]


def test_the_watcher_survives_the_etcd_restart(own_cluster: Any) -> None:
    node = own_cluster.nodes["o0"]
    host, port = node.url.split("//", 1)[1].split(":")
    client = etcd3.Client(host, int(port), timeout=5)
    seen: "list[Any]" = []
    # Enough retries to outlast the restart on a loaded runner: the retry
    # loop burns its budget while etcd is down or still warming up.
    watcher = client.Watcher(key="wf-rs", max_retries=30)
    watcher.onEvent(lambda e: seen.append(e))
    watcher.runDaemon()
    time.sleep(0.5)
    client.put("wf-rs", "before")
    time.sleep(0.5)
    node.container.stop(timeout=5)
    time.sleep(1.0)
    node.container.start()
    node.wait_healthy()
    client.put("wf-rs", "after")
    deadline = time.monotonic() + 45
    while time.monotonic() < deadline and not any(e.value == b"after" for e in seen):
        time.sleep(0.3)
    watcher.stop()
    client.close()
    values = [e.value for e in seen]
    failures = f"values={values}, errors={list(watcher.errors)}"
    assert b"before" in values, failures
    assert b"after" in values, failures
    assert watcher.errors, "the restart must have produced errors"
    assert watcher.watching is False


def test_the_watcher_exhausts_the_retries(own_cluster: Any) -> None:
    node = own_cluster.nodes["o1"]
    host, port = node.url.split("//", 1)[1].split(":")
    client = etcd3.Client(host, int(port), timeout=5)
    client.put("wf-ex", "0")
    watcher = client.Watcher(key="wf-ex", max_retries=1)
    watcher.onEvent(lambda e: None)
    watcher.runDaemon()
    time.sleep(0.5)
    node.container.stop(timeout=5)
    time.sleep(1.0)
    deadline = time.monotonic() + 20
    while time.monotonic() < deadline and watcher.watching:
        time.sleep(0.3)
    assert watcher.watching is False
    assert len(watcher.errors) == 1
    client.close()


def test_the_first_creation_on_a_dead_etcd(own_cluster: Any) -> None:
    node = own_cluster.nodes["o2"]
    host, port = node.url.split("//", 1)[1].split(":")
    client = etcd3.Client(host, int(port), timeout=5)
    node.container.stop(timeout=5)
    time.sleep(1.0)
    try:
        watcher = client.Watcher(key="wf-dead")
        with pytest.raises(ConnectionFailedError):
            watcher.watch_once(timeout=5)
        runner = client.Watcher(key="wf-dead")
        runner.onEvent(lambda e: None)
        with pytest.raises(ConnectionFailedError):
            runner.run()
    finally:
        node.container.start()
        node.wait_healthy()
    client.close()


def test_the_compaction_on_the_first_creation(client: etcd3.Client) -> None:
    client.put("wf-cp", "v")
    boundary = client.status().header.revision
    client.put("wf-cp2", "v")
    client.compact(boundary)
    watcher = client.Watcher(key="wf-cp", start_revision=boundary - 1)
    with pytest.raises(Etcd3WatchCanceled) as excinfo:
        watcher.watch_once(timeout=5)
    assert excinfo.value.error == "watch on compacted revision: %d" % (boundary - 1)
    assert excinfo.value.resp.canceled is True
    assert excinfo.value.resp.compact_revision == boundary


def test_the_compaction_during_a_reconnect(own_cluster: Any) -> None:
    """A watcher that reconnects into a compacted history: the cancel is
    recorded and the watch continues from the compaction boundary."""
    node = own_cluster.nodes["o0"]
    host, port = node.url.split("//", 1)[1].split(":")
    client = etcd3.Client(host, int(port), timeout=5)
    client.put("wf-cpr/seed", "v")
    watcher = client.Watcher(key="wf-cpr/", prefix=True, no_put=True, no_delete=True, max_retries=30)
    watcher.onEvent(lambda event: None)
    watcher.runDaemon()
    time.sleep(0.5)
    stale = watcher.revision
    assert stale is not None

    other_host, other_port = own_cluster.nodes["o1"].url.split("//", 1)[1].split(":")
    other = etcd3.Client(other_host, int(other_port), timeout=5)
    other.put("wf-cpr/a", "1")
    other.put("wf-cpr/b", "2")
    boundary = other.status().header.revision
    other.compact(boundary)  # the watcher's revision is compacted away

    # The reconnect, deterministically. The shim records failures from the
    # first mid-stream read, but a create failure raises right away
    # (`retries == 0`, like upstream) — so break the read, not a create:
    # swap in a fresh client and close the old one. The live stream dies
    # with a recorded connection failure, and the retry (0.2 s later)
    # creates on the fresh client, whose resume lands in the compacted
    # history, where the cancel is what etcd answers with. (A server
    # restart used to provide the break, but after it the watch creates
    # could hang past the client timeout — observed on 3.5.37 as 20
    # consecutive timeouts — making the test a transport lottery.)
    fresh = etcd3.Client(host, int(port), timeout=5)
    watcher.client = fresh
    client.close()  # the watcher's stream dies; the failure is recorded

    def canceled(errors: Any) -> bool:
        return any(isinstance(err, Etcd3WatchCanceled) for err in errors)

    deadline = time.monotonic() + 30
    while time.monotonic() < deadline and not (
        canceled(watcher.errors) and watcher.revision is not None and watcher.revision >= boundary
    ):
        time.sleep(0.3)
    # The cancel is recorded, and the watch continues from the compaction
    # boundary: alive, past the boundary, still watching.
    assert canceled(watcher.errors), (
        f"errors={list(watcher.errors)}, watching={watcher.watching}"
    )
    assert watcher.revision >= boundary
    assert watcher.watching is True
    watcher.stop()
    fresh.close()
    other.close()


def test_stop_detaches_a_wedged_watcher_thread() -> None:
    """A watcher thread wedged in a watch creation that never returns —
    the shape of a native call against a server that accepts and stays
    silent — must not hold `stop()` forever: the join is bounded, the
    thread is detached with a warning, and `watching` lands on False.
    Lives in the integration suite (not unit): it builds a native client,
    which the unit battery must never do."""
    client = etcd3.Client("127.0.0.1", 1, timeout=5)
    watcher = client.Watcher(key="wf-wedge", max_retries=1)
    watcher.onEvent(lambda event: None)

    def wedged_create(**kwargs: object) -> object:
        time.sleep(10_000)

    original = client.watch_create
    client.watch_create = wedged_create  # type: ignore[method-assign]
    watcher.STOP_JOIN_TIMEOUT = 0.5  # keep the test fast
    watcher.runDaemon()
    time.sleep(0.3)  # the thread enters the wedged creation
    started = time.monotonic()
    watcher.stop()
    elapsed = time.monotonic() - started

    assert watcher.watching is False
    assert elapsed < 5, f"stop() took {elapsed:.1f}s, expected the bounded join"
    client.watch_create = original  # type: ignore[method-assign]
    client.close()
