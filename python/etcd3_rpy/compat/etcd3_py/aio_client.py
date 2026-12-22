"""The asynchronous client of the etcd3-py layer.

The same surface as the sync client, as coroutines over the native
async client: the API mixins are shared, only the transport differs.
The utilities (:class:`Txn`, :class:`Watcher`, :class:`Lease`,
:class:`Lock`) belong to the sync client, like upstream's — here they
exist as inherited factories and fail on use.
"""

import asyncio
import queue
from typing import Any

from etcd3_rpy.exceptions import EtcdCompacted, EtcdError, EtcdRuntimeError, EtcdAuthFailed

from ._convert import decode_header, snapshot_chunk
from .errors import ConnectionFailedError, ConnectionTimeoutError, Etcd3Exception
from .apis import AuthAPI, ClusterAPI, ExtraAPI, KVAPI, LeaseAPI, LockAPI, MaintenanceAPI, WatchAPI
from .apis.watch import _GRACE, _event_revision, _event_model, _watch_arguments
from .baseclient import BaseClient
from .errors import ConnectionFailedError, ConnectionTimeoutError, Etcd3Exception
from .models import etcdserverpbSnapshotResponse, etcdserverpbWatchResponse

__all__ = ["AioClient"]

_EMPTY = object()


class _AsyncStreamBase:
    """The lazy start both async streams share."""

    def __init__(self, client: "AioClient") -> None:
        self._client = client
        self._started = False

    async def _start(self) -> None:
        raise NotImplementedError

    async def _ensure_started(self) -> None:
        if not self._started:
            self._started = True
            await self._start()


class AsyncModelizedWatchStream(_AsyncStreamBase):
    """The gateway-shaped watch responses of the async client."""

    def __init__(self, client: "AioClient", arguments: "dict[str, Any]", timeout: "float | None") -> None:
        super().__init__(client)
        self._arguments = arguments
        self._timeout = timeout
        self._queue: "queue.Queue[Any] | None" = None
        self._task: Any = None
        self._loop: Any = None
        self._closed = False
        self._header: "dict[str, Any] | None" = None
        self._iterator: Any = None
        self._created_sent = False

    def __aiter__(self) -> "AsyncModelizedWatchStream":
        return self

    async def __anext__(self) -> Any:
        await self._ensure_started()
        if self._closed:
            raise StopAsyncIteration
        if self._iterator is None:
            self._iterator = self._next_response()
        try:
            return await self._iterator.__anext__()
        except ConnectionTimeoutError:
            # the read timed out; the stream stays alive
            self._iterator = None
            raise
        except StopAsyncIteration:
            self._iterator = None
            raise

    async def _next_response(self) -> Any:
        # The created mark: the gateway confirmed the watch first; a
        # new reader after a timed-out read must not repeat it.
        assert self._header is not None
        if not self._created_sent:
            self._created_sent = True
            yield etcdserverpbWatchResponse(header=dict(self._header), created=True)
        held: "list[Any]" = [_EMPTY]
        while True:
            item = held[0]
            if item is not _EMPTY:
                held[0] = _EMPTY
                if isinstance(item, tuple):
                    await self._raise_stream_error(item[1])
            else:
                deadline = None if self._timeout is None else asyncio.get_running_loop().time() + self._timeout
                kind, item = await self._take(_remaining(deadline))
                if kind == "timeout":
                    # The stream stays alive; the next read continues it.
                    raise ConnectionTimeoutError()
                if kind == "closed":
                    return
                if kind == "error":
                    if isinstance(item, EtcdCompacted):
                        yield self._cancel_response(item)
                        raise ConnectionFailedError() from item
                    await self._raise_stream_error(item)
            revision = _event_revision(item)
            events = [_event_model(item)]
            while True:
                try:
                    grace = asyncio.get_running_loop().time() + _GRACE
                    kind, following = await self._take(_remaining(grace))
                except ConnectionTimeoutError:
                    break  # the grace window closed: the group is done
                if kind == "timeout":
                    break
                if kind == "closed":
                    held[0] = None
                    break
                if kind == "error":
                    held[0] = ("error", following)
                    break
                if _event_revision(following) == revision:
                    events.append(_event_model(following))
                    continue
                held[0] = following
                break
            header = dict(self._header)
            header["revision"] = revision
            yield etcdserverpbWatchResponse(events=events, header=header)
            if held[0] is None:
                return

    def _cancel_response(self, item: EtcdCompacted) -> Any:
        """The cancel response the gateway sent on a compacted watch."""
        return etcdserverpbWatchResponse(
            header=dict(self._header or {}),
            canceled=True,
            compact_revision=item.compact_revision,
            cancel_reason=item.reason,
        )

    async def _take(self, timeout: "float | None") -> "tuple[str, Any]":
        """The next queue item, off the loop's thread."""
        assert self._queue is not None

        def get() -> "tuple[str, Any]":
            assert self._queue is not None
            if timeout is None:
                return ("event", self._queue.get())
            try:
                return ("event", self._queue.get(timeout=max(timeout, 0.0)))
            except queue.Empty:
                return ("timeout", None)

        return await asyncio.get_running_loop().run_in_executor(None, get)

    async def _start(self) -> None:
        self._header = await self._client._refresh_header()
        native = await self._client._open_watch(self._arguments)
        self._queue = queue.Queue()
        self._loop = asyncio.get_running_loop()
        self._task = self._loop.create_task(self._feed(native))

    async def _feed(self, native: Any) -> None:
        assert self._queue is not None
        try:
            async for event in native:
                self._queue.put(event)
        except Exception as exc:  # noqa: BLE001 - delivered to the reader
            self._queue.put(exc)
        self._queue.put(None)

    async def _raise_stream_error(self, item: Exception) -> None:
        if isinstance(item, EtcdError):
            self._client._translate(item)  # raises the layer's exception
        raise ConnectionFailedError() from item

    def close(self) -> Any:
        """Stop the watch; safe to call more than once.

        Returns a coroutine when there is a loop to stop it on.
        """
        self._closed = True
        if self._task is not None and not self._task.done():
            self._task.cancel()
        if self._loop is not None:
            return self._loop.create_task(self._noop())
        return _noop_coro()

    async def _noop(self) -> None:
        return None

    async def __aenter__(self) -> "AsyncModelizedWatchStream":
        await self._ensure_started()
        return self

    async def __aexit__(self, exc_type: Any, exc_val: Any, exc_tb: Any) -> None:
        result = self.close()
        if hasattr(result, "__await__"):
            await result


async def _noop_coro() -> None:
    return None


def _remaining(deadline: "float | None") -> "float | None":
    if deadline is None:
        return None
    return max(deadline - asyncio.get_running_loop().time(), 0.0)


class AsyncSnapshotStream(_AsyncStreamBase):
    """The snapshot chunks of the async client, as models."""

    def __init__(self, client: "AioClient") -> None:
        super().__init__(client)
        self._stream: Any = None

    def __aiter__(self) -> "AsyncSnapshotStream":
        return self

    async def __anext__(self) -> Any:
        await self._ensure_started()
        if self._stream is None:
            raise StopAsyncIteration
        try:
            chunk = await self._stream.__anext__()
        except StopAsyncIteration:
            self._stream = None
            raise
        return snapshot_chunk(chunk)

    async def _start(self) -> None:
        self._stream = await self._client._open_snapshot()


class AioClient(
    BaseClient,
    KVAPI,
    LeaseAPI,
    WatchAPI,
    LockAPI,
    AuthAPI,
    MaintenanceAPI,
    ClusterAPI,
    ExtraAPI,
):
    """The old asynchronous ``etcd3.AioClient``, on the native bridge.

    The connection opens lazily at the first call, credentials
    included: the constructor never reaches the network. ``timeout``
    bounds each awaited call; a timed-out operation finishes in the
    background.
    """

    def _new_native_client(self, username: "str | None" = None, password: "str | None" = None) -> Any:
        return None  # the connection opens at the first awaited call

    async def _aclient(self) -> Any:
        if self._closed:
            raise EtcdRuntimeError("the client is closed")
        if self._native_client is None:
            import etcd3_rpy

            self._native_client = await etcd3_rpy.AsyncClient.connect(
                [self.baseurl], **self._connect_kwargs(self.username, self.password)
            )
            if self.username is not None:
                self.token = "authenticated"
        return self._native_client

    async def _open_watch(self, arguments: "dict[str, Any]") -> Any:
        nc = await self._aclient()
        return await nc.watch.watch(**arguments)

    async def _open_snapshot(self) -> Any:
        nc = await self._aclient()
        return await nc.maintenance.snapshot()

    async def _run(self, fn: Any) -> Any:
        """Await one native operation against the client deadline."""
        try:
            nc = await self._aclient()
            if self.timeout is None:
                return await fn(nc)
            return await asyncio.wait_for(asyncio.shield(fn(nc)), self.timeout)
        except (asyncio.TimeoutError, TimeoutError):
            raise ConnectionTimeoutError() from None
        except Etcd3Exception:
            raise
        except EtcdError as exc:
            self._translate(exc)

    async def _run_decode(self, fn: Any, build: Any) -> Any:
        return build(await self._run(fn))

    async def _run_with_header(self, fn: Any, build: Any) -> Any:
        header = await self._refresh_header()
        answer = await self._run(fn)
        return build(answer, header)

    async def _refresh_header(self) -> "dict[str, Any]":  # type: ignore[override]
        status = await self._run(lambda nc: nc.maintenance.status())
        return decode_header(status.header) or {}

    # -- identity ----------------------------------------------------------

    async def auth(self, username: "str | None" = None, password: "str | None" = None) -> None:  # type: ignore[override]
        """Authenticate as the given user, or as the constructor's one."""
        if (self.username, self.password) == (username, password):
            return
        if username is None and password is None:
            username, password = self.username, self.password
        try:
            import etcd3_rpy

            fresh = await etcd3_rpy.AsyncClient.connect(
                [self.baseurl], **self._connect_kwargs(username, password)
            )
        except EtcdAuthFailed as exc:
            self._translate(exc)
        self._retire(self._native_client)
        self._native_client = fresh
        self.username = username
        self.password = password
        self.token = "authenticated" if username is not None else None

    async def close(self) -> None:  # type: ignore[override]
        """Close the client; later calls raise ``EtcdRuntimeError``."""
        if self._closed:
            return
        self._closed = True
        retired, self._retired = self._retired, []
        native, self._native_client = self._native_client, None
        for client in (native, *retired):
            if client is None:
                continue
            try:
                result = client.close()
                if hasattr(result, "__await__"):
                    await result
            except Exception:  # noqa: BLE001 - already gone
                pass

    # -- the stream forms ----------------------------------------------------

    def watch_create(
        self,
        key: Any = None,
        range_end: Any = None,
        start_revision: "int | None" = None,
        progress_notify: Any = None,
        prev_kv: Any = None,
        prefix: bool = False,
        all: bool = False,
        no_put: bool = False,
        no_delete: bool = False,
        **kwargs: Any,
    ) -> AsyncModelizedWatchStream:
        """WatchCreate creates an async watch stream on a key or key range."""
        arguments, timeout = _watch_arguments(
            key,
            range_end=range_end,
            start_revision=start_revision,
            progress_notify=progress_notify,
            prev_kv=prev_kv,
            prefix=prefix,
            all=all,
            no_put=no_put,
            no_delete=no_delete,
            extra=kwargs,
        )
        per_call = timeout if timeout is not None else self.timeout
        return AsyncModelizedWatchStream(self, arguments, per_call)

    def snapshot(self) -> AsyncSnapshotStream:
        """Snapshot streams the backend database as async-iterated models."""
        return AsyncSnapshotStream(self)

    async def __aenter__(self) -> "AioClient":
        return self

    async def __aexit__(self, exc_type: Any, exc_val: Any, exc_tb: Any) -> None:
        await self.close()
