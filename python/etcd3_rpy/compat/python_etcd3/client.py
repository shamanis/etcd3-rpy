"""The python-etcd3 client, on the native synchronous client.

Every method translates its arguments into one call of the native
``etcd3_rpy.Client`` sub-APIs and the native errors into the layer's
exception classes (see :mod:`.exceptions`). The responses are the
native objects, whose fields carry the protobuf names python-etcd3 code
reads; thin wrappers exist only where python-etcd3 code addresses the
protobuf envelope itself (transaction answers, lease renewals, watch
responses).

The ``timeout`` argument of python-etcd3 limits every blocking
operation: the call runs on a daemon thread and the caller stops
waiting with ``ConnectionTimeoutError`` once the deadline passes — the
operation itself is not cancelled and finishes in the background.
Iteration of an already created watch is never time-limited.
"""

import threading
import time
from collections.abc import Callable, Iterator
from functools import partial
from typing import Any, TypeVar, TypeAlias

from etcd3_rpy._native import (
    Client as _NativeClient,
    DeleteResponse as _DeleteResponse,
    GetResponse as _GetResponse,
    KeyValue as _KeyValue,
    PutResponse as _PutResponse,
    ResponseHeader as _ResponseHeader,
    TxnOp as _NativeTxnOp,
    TxnResponse as _TxnResponse,
    WatchStream as _WatchStream,
)
from etcd3_rpy.exceptions import EtcdError, EtcdLeaseExpired

from . import etcdrpc
from . import leases as leases_module
from . import locks as locks_module
from . import members as members_module
from . import transactions
from . import utils
from . import watch as watch_module
from .._stream import _WatchCore
from .exceptions import (
    ConnectionTimeoutError,
    WatchTimedOut,
    _handle_errors,
    _handle_errors_gen,
    translate_error,
)
from .watch import WatchResponse

__all__ = ["Alarm", "Etcd3Client", "KVMetadata", "Status", "Transactions", "client"]

_T = TypeVar("_T")

_WatchHandle: TypeAlias = "_WatchCore"

_ALARM_NUMBERS = {
    "NONE": etcdrpc.NONE,
    "NOSPACE": etcdrpc.NOSPACE,
    "CORRUPT": etcdrpc.CORRUPT,
}

_ALARM_TYPES = {"none": etcdrpc.NONE, "no space": etcdrpc.NOSPACE}


def _alarm_number(alarm: str) -> int:
    """The python-etcd3 number of a native alarm name."""
    number = _ALARM_NUMBERS.get(alarm)
    if number is not None:
        return number
    try:
        # An alarm type this library does not know arrives as a decimal
        # string, the way the native client spells it.
        return int(alarm)
    except ValueError:
        return etcdrpc.NONE


def _call_with_deadline(
    timeout: float | None, fn: Callable[[], _T], expired: type[Exception]
) -> _T:
    """Run ``fn``, giving up on waiting for it after ``timeout`` seconds.

    The call itself is not cancelled: a timed-out call keeps running on
    its daemon thread and its result is dropped. A ``None`` timeout runs
    ``fn`` directly, without a thread.
    """
    if timeout is None:
        return fn()
    result: list[_T] = []
    failure: list[BaseException] = []

    def runner() -> None:
        try:
            result.append(fn())
        except BaseException as exc:
            failure.append(exc)

    worker = threading.Thread(target=runner, daemon=True)
    worker.start()
    worker.join(timeout)
    if worker.is_alive():
        raise expired()
    if failure:
        raise failure[0]
    return result[0]


class Transactions:
    """The comparison builders and operations of python-etcd3."""

    def __init__(self) -> None:
        self.value: type[transactions.Value] = transactions.Value
        self.version: type[transactions.Version] = transactions.Version
        self.create: type[transactions.Create] = transactions.Create
        self.mod: type[transactions.Mod] = transactions.Mod

        self.put: type[transactions.Put] = transactions.Put
        self.get: type[transactions.Get] = transactions.Get
        self.delete: type[transactions.Delete] = transactions.Delete
        self.txn: type[transactions.Txn] = transactions.Txn


class KVMetadata:
    """The metadata of a key-value pair read from etcd."""

    def __init__(self, keyvalue: _KeyValue, header: _ResponseHeader | None) -> None:
        self.key: bytes = keyvalue.key
        self.create_revision: int = keyvalue.create_revision
        self.mod_revision: int = keyvalue.mod_revision
        self.version: int = keyvalue.version
        self.lease_id: int = keyvalue.lease
        self.response_header: _ResponseHeader | None = header


class Status:
    """The status of the responding member."""

    def __init__(
        self,
        version: str,
        db_size: int,
        leader: "members_module.Member | None",
        raft_index: int,
        raft_term: int,
    ) -> None:
        self.version: str = version
        self.db_size: int = db_size
        self.leader: members_module.Member | None = leader
        self.raft_index: int = raft_index
        self.raft_term: int = raft_term


class Alarm:
    """An alarm of the cluster."""

    def __init__(self, alarm_type: int, member_id: int) -> None:
        self.alarm_type: int = alarm_type
        self.member_id: int = member_id


class _TxnResponseAdapter:
    """A nested transaction answer with the ``response_txn`` spelling."""

    def __init__(self, response: _TxnResponse) -> None:
        self.header: _ResponseHeader = response.header
        self.succeeded: bool = response.succeeded
        self.responses: list[_ResponseOp] = [
            _ResponseOp(item) for item in response.responses
        ]


class _ResponseOp:
    """One answer of an executed transaction branch.

    Addresses the answer by kind the way the protobuf ``ResponseOp``
    did: ``response_put``, ``response_range``, ``response_delete_range``
    or ``response_txn``, with :meth:`WhichOneof` naming the set one.
    """

    def __init__(
        self, response: _PutResponse | _GetResponse | _DeleteResponse | _TxnResponse
    ) -> None:
        self.response_put: _PutResponse | None = None
        self.response_range: _GetResponse | None = None
        self.response_delete_range: _DeleteResponse | None = None
        self.response_txn: _TxnResponseAdapter | None = None
        if isinstance(response, _PutResponse):
            self.response_put = response
        elif isinstance(response, _GetResponse):
            self.response_range = response
        elif isinstance(response, _DeleteResponse):
            self.response_delete_range = response
        else:
            self.response_txn = _TxnResponseAdapter(response)

    def WhichOneof(self, oneof: str) -> str | None:
        """The name of the set answer, the protobuf oneof spelling."""
        if oneof != "response":
            raise ValueError(f"unknown oneof field: {oneof}")
        if self.response_put is not None:
            return "response_put"
        if self.response_range is not None:
            return "response_range"
        if self.response_delete_range is not None:
            return "response_delete_range"
        if self.response_txn is not None:
            return "response_txn"
        return None


class Etcd3Client:
    """A client that speaks the python-etcd3 API through etcd3-rpy."""

    def __init__(
        self,
        host: str = "localhost",
        port: int = 2379,
        ca_cert: str | None = None,
        cert_key: str | None = None,
        cert_cert: str | None = None,
        timeout: float | None = None,
        user: str | None = None,
        password: str | None = None,
        grpc_options: list[tuple[str, Any]] | None = None,
    ) -> None:
        self._url = "{host}:{port}".format(host=host, port=port)
        self.metadata = None
        self.timeout: float | None = timeout
        self.grpc_options: list[tuple[str, Any]] | None = grpc_options

        cred_params = [c is not None for c in (user, password)]
        if any(cred_params) and not all(cred_params):
            raise Exception(
                "if using authentication credentials both user and password "
                "must be specified."
            )

        cert_params = [c is not None for c in (cert_cert, cert_key)]
        if any(cert_params) and not all(cert_params):
            raise ValueError(
                "to use a secure channel ca_cert is required by itself, "
                "or cert_cert and cert_key must both be specified."
            )
        secure = ca_cert is not None or all(cert_params)
        self.uses_secure_channel: bool = secure

        scheme = "https" if secure else "http"
        try:
            self._client = _NativeClient.connect(
                ["{scheme}://{url}".format(scheme=scheme, url=self._url)],
                user=user,
                password=password,
                ca_cert=ca_cert,
                cert=cert_cert,
                key=cert_key,
            )
        except EtcdError as exc:
            translate_error(exc)
        self._kv = self._client.kv
        self._watch = self._client.watch
        self._lease = self._client.lease
        self._cluster = self._client.cluster
        self._maintenance = self._client.maintenance

        self.transactions = Transactions()
        self._watches: dict[int, _WatchHandle] = {}
        self._watch_counter = 0
        self._watch_lock = threading.Lock()

    def _call(self, fn: Callable[[], _T]) -> _T:
        return _call_with_deadline(self.timeout, fn, ConnectionTimeoutError)

    def _call_watch(self, fn: Callable[[], _T]) -> _T:
        return _call_with_deadline(self.timeout, fn, WatchTimedOut)

    def close(self) -> None:
        """Close the client; running watches are stopped with it."""
        try:
            self._client.close()
        except EtcdError:
            pass
        for core in list(self._watches.values()):
            core.cancel()
        self._watches.clear()

    def __enter__(self) -> "Etcd3Client":
        return self

    def __exit__(
        self,
        exception_type: type[BaseException] | None,
        exception_value: BaseException | None,
        traceback: Any,
    ) -> None:
        self.close()

    # -- reads ---------------------------------------------------------

    def _build_get_range_request(
        self,
        key: str | bytes,
        range_end: str | bytes | None = None,
        limit: int | None = None,
        revision: int | None = None,
        sort_order: str | None = None,
        sort_target: str | None = "key",
        serializable: bool = False,
        keys_only: bool = False,
        count_only: bool | None = None,
        min_mod_revision: int | None = None,
        max_mod_revision: int | None = None,
        min_create_revision: int | None = None,
        max_create_revision: int | None = None,
    ) -> dict[str, Any]:
        if sort_order is None:
            order = "NONE"
        elif sort_order == "ascend":
            order = "ASCEND"
        elif sort_order == "descend":
            order = "DESCEND"
        else:
            raise ValueError('unknown sort order: "{}"'.format(sort_order))

        if sort_target is None or sort_target == "key":
            target = "KEY"
        elif sort_target == "version":
            target = "VERSION"
        elif sort_target == "create":
            target = "CREATE"
        elif sort_target == "mod":
            target = "MOD"
        elif sort_target == "value":
            target = "VALUE"
        else:
            raise ValueError(
                'sort_target must be one of "key", '
                '"version", "create", "mod" or "value"'
            )

        options: dict[str, Any] = {
            "key": utils.to_bytes(key),
            "sort_order": order,
            "sort_target": target,
            "serializable": serializable,
            "keys_only": keys_only,
        }
        if range_end is not None:
            options["range_end"] = utils.to_bytes(range_end)
        if limit is not None:
            options["limit"] = limit
        if revision is not None:
            options["revision"] = revision
        if count_only is not None:
            options["count_only"] = count_only
        if min_mod_revision is not None:
            options["min_mod_revision"] = min_mod_revision
        if max_mod_revision is not None:
            options["max_mod_revision"] = max_mod_revision
        if min_create_revision is not None:
            options["min_create_revision"] = min_create_revision
        if max_create_revision is not None:
            options["max_create_revision"] = max_create_revision
        return options

    def _range_read(self, options: dict[str, Any]) -> _GetResponse:
        return self._call(lambda: self._kv.get_range(**options))

    @_handle_errors
    def get_response(
        self, key: str | bytes, serializable: bool = False, **kwargs: Any
    ) -> _GetResponse:
        """Get the full read response of a single key."""
        return self._range_read(
            self._build_get_range_request(key, serializable=serializable, **kwargs)
        )

    def get(self, key: str | bytes, **kwargs: Any) -> "tuple[bytes, KVMetadata] | tuple[None, None]":
        """Get the value of a key from etcd.

        :param key: key in etcd to get
        :param serializable: whether to allow serializable reads. This can
            result in stale reads
        :returns: value of key and metadata, or ``(None, None)`` for a
            key that does not exist
        :rtype: bytes, ``KVMetadata``
        """
        range_response = self.get_response(key, **kwargs)
        if range_response.count < 1:
            return None, None
        kv = range_response.kvs[-1]
        return kv.value, KVMetadata(kv, range_response.header)

    @_handle_errors
    def get_prefix_response(self, key_prefix: str | bytes, **kwargs: Any) -> _GetResponse:
        """Get a range of keys with a prefix."""
        if any(kwarg in kwargs for kwarg in ("key", "range_end")):
            raise TypeError("Don't use key or range_end with prefix")

        return self._range_read(
            self._build_get_range_request(
                key_prefix,
                range_end=utils.increment_last_byte(utils.to_bytes(key_prefix)),
                **kwargs,
            )
        )

    def get_prefix(
        self, key_prefix: str | bytes, **kwargs: Any
    ) -> "Iterator[tuple[bytes, KVMetadata]]":
        """Get a range of keys with a prefix.

        :param key_prefix: first key in range
        :param keys_only: if True, retrieve only the keys, not the values

        :returns: sequence of (value, metadata) tuples
        """
        range_response = self.get_prefix_response(key_prefix, **kwargs)
        return (
            (kv.value, KVMetadata(kv, range_response.header))
            for kv in range_response.kvs
        )

    @_handle_errors
    def get_range_response(
        self,
        range_start: str | bytes,
        range_end: str | bytes,
        sort_order: str | None = None,
        sort_target: str | None = "key",
        **kwargs: Any,
    ) -> _GetResponse:
        """Get a range of keys."""
        return self._range_read(
            self._build_get_range_request(
                range_start,
                range_end=range_end,
                sort_order=sort_order,
                sort_target=sort_target,
                **kwargs,
            )
        )

    def get_range(
        self, range_start: str | bytes, range_end: str | bytes, **kwargs: Any
    ) -> "Iterator[tuple[bytes, KVMetadata]]":
        """Get a range of keys.

        :param range_start: first key in range
        :param range_end: last key in range
        :returns: sequence of (value, metadata) tuples
        """
        range_response = self.get_range_response(
            range_start, range_end, **kwargs
        )
        for kv in range_response.kvs:
            yield (kv.value, KVMetadata(kv, range_response.header))

    @_handle_errors
    def get_all_response(
        self,
        sort_order: str | None = None,
        sort_target: str | None = "key",
        keys_only: bool = False,
    ) -> _GetResponse:
        """Get the full read response of every key stored in etcd."""
        return self._range_read(
            self._build_get_range_request(
                b"\0",
                range_end=b"\0",
                sort_order=sort_order,
                sort_target=sort_target,
                keys_only=keys_only,
            )
        )

    def get_all(self, **kwargs: Any) -> "Iterator[tuple[bytes, KVMetadata]]":
        """Get all keys currently stored in etcd.

        :param keys_only: if True, retrieve only the keys, not the values
        :returns: sequence of (value, metadata) tuples
        """
        range_response = self.get_all_response(**kwargs)
        for kv in range_response.kvs:
            yield (kv.value, KVMetadata(kv, range_response.header))

    # -- writes and deletes --------------------------------------------

    @_handle_errors
    def put(
        self,
        key: str | bytes,
        value: str | bytes,
        lease: Any = None,
        prev_kv: bool = False,
    ) -> _PutResponse:
        """Save a value to etcd.

        :param key: key in etcd to set
        :param value: value to set key to
        :param lease: lease to associate with this key: a
            :class:`.Lease`, or the identifier of one
        :param prev_kv: return the previous key-value pair
        :returns: a response containing a header and the ``prev_kv``
        """
        return self._call(
            lambda: self._kv.put(
                utils.to_bytes(key),
                utils.to_bytes(value),
                lease=utils.lease_to_id(lease),
                prev_kv=prev_kv,
            )
        )

    @_handle_errors
    def put_if_not_exists(
        self, key: str | bytes, value: str | bytes, lease: Any = None
    ) -> bool:
        """Atomically put a value only if the key previously had no value.

        :returns: ``True`` if the put was successful, else ``False``
        """
        status, _ = self.transaction(
            compare=[self.transactions.create(key) == "0"],
            success=[self.transactions.put(key, value, lease=lease)],
            failure=[],
        )
        return status

    @_handle_errors
    def replace(
        self,
        key: str | bytes,
        initial_value: str | bytes,
        new_value: str | bytes,
    ) -> bool:
        """Atomically replace the value of a key with a new value.

        Compares the current value of the key, then replaces it with a
        new one if it equals ``initial_value``.

        :returns: ``True`` if the replace was successful, else ``False``
        """
        status, _ = self.transaction(
            compare=[self.transactions.value(key) == initial_value],
            success=[self.transactions.put(key, new_value)],
            failure=[],
        )
        return status

    @_handle_errors
    def delete(
        self, key: str | bytes, prev_kv: bool = False, return_response: bool = False
    ) -> "bool | _DeleteResponse":
        """Delete a single key in etcd.

        :param key: key in etcd to delete
        :param prev_kv: return the deleted key-value pair
        :param return_response: return the full response
        :returns: whether the key was deleted, or — with
            ``return_response`` — the response with a header, the number
            of deleted keys and ``prev_kvs``
        """
        delete_response = self._call(
            lambda: self._kv.delete(utils.to_bytes(key), prev_kv=prev_kv)
        )
        if return_response:
            return delete_response
        return delete_response.deleted >= 1

    @_handle_errors
    def delete_prefix(self, prefix: str | bytes) -> _DeleteResponse:
        """Delete a range of keys with a prefix in etcd."""
        return self._call(
            lambda: self._kv.delete(
                utils.to_bytes(prefix),
                range_end=utils.increment_last_byte(utils.to_bytes(prefix)),
            )
        )

    # -- transactions --------------------------------------------------

    def _ops_to_requests(self, ops: Any) -> "list[_NativeTxnOp]":
        """Build the native operations of a transaction branch.

        Takes a list of ``transactions.{Put, Get, Delete, Txn}`` objects;
        a ``None`` branch raises ``TypeError``, the way python-etcd3 did.
        """
        request_ops = []
        for op in ops:
            if isinstance(op, transactions.Put):
                request_ops.append(
                    _NativeTxnOp.put(
                        utils.to_bytes(op.key),
                        utils.to_bytes(op.value),
                        lease=utils.lease_to_id(op.lease),
                        prev_kv=op.prev_kv,
                    )
                )
            elif isinstance(op, transactions.Get):
                range_end = (
                    None if op.range_end is None else utils.to_bytes(op.range_end)
                )
                request_ops.append(
                    _NativeTxnOp.get(utils.to_bytes(op.key), range_end=range_end)
                )
            elif isinstance(op, transactions.Delete):
                range_end = (
                    None if op.range_end is None else utils.to_bytes(op.range_end)
                )
                request_ops.append(
                    _NativeTxnOp.delete(
                        utils.to_bytes(op.key),
                        range_end=range_end,
                        prev_kv=op.prev_kv,
                    )
                )
            elif isinstance(op, transactions.Txn):
                compare = [c.build_message() for c in op.compare]
                success_ops = self._ops_to_requests(
                    op.success if op.success is not None else []
                )
                failure_ops = self._ops_to_requests(
                    op.failure if op.failure is not None else []
                )
                request_ops.append(
                    _NativeTxnOp.txn(
                        compare=compare,
                        success=success_ops,
                        failure=failure_ops,
                    )
                )
            else:
                raise Exception("Unknown request class {}".format(op.__class__))
        return request_ops

    @_handle_errors
    def transaction(
        self,
        compare: "list[transactions.BaseCompare]",
        success: "list[Any] | None" = None,
        failure: "list[Any] | None" = None,
    ) -> "tuple[bool, list[Any]]":
        """Perform a transaction.

        Example usage::

            etcd.transaction(
                compare=[
                    etcd.transactions.value('/doot/testing') == 'doot',
                    etcd.transactions.version('/doot/testing') > 0,
                ],
                success=[
                    etcd.transactions.put('/doot/testing', 'success'),
                ],
                failure=[
                    etcd.transactions.put('/doot/testing', 'failure'),
                ]
            )

        :param compare: a list of comparisons to make
        :param success: a list of operations to perform if all the
            comparisons are true
        :param failure: a list of operations to perform if any of the
            comparisons is false
        :return: a tuple of (operation status, responses): for ``put``,
            ``delete`` and a nested transaction the response arrives
            wrapped by kind (``response_put``, ``response_range``,
            ``response_delete_range``, ``response_txn``); for a ``get``
            — the list of ``(value, KVMetadata)`` tuples it read
        """
        compare_messages = [c.build_message() for c in compare]
        # python-etcd3 accepted ``None`` branches in its signature and
        # then failed on them with a ``TypeError``; the defaults mean
        # "no operations" here.
        success_ops = self._ops_to_requests(
            success if success is not None else []
        )
        failure_ops = self._ops_to_requests(
            failure if failure is not None else []
        )

        txn_response = self._call(
            lambda: self._kv.txn(
                compare=compare_messages,
                success=success_ops,
                failure=failure_ops,
            )
        )

        responses: list[Any] = []
        for response in txn_response.responses:
            if isinstance(response, _GetResponse):
                responses.append(
                    [
                        (kv.value, KVMetadata(kv, txn_response.header))
                        for kv in response.kvs
                    ]
                )
            else:
                responses.append(_ResponseOp(response))

        return txn_response.succeeded, responses

    # -- watch ---------------------------------------------------------

    def _open_stream(
        self,
        key: str | bytes,
        *,
        range_end: str | bytes | None = None,
        start_revision: int | None = None,
        prev_kv: bool = False,
        progress_notify: bool = False,
        filters: "list[int] | None" = None,
    ) -> _WatchStream:
        """Open the native watch stream of one watch form.

        ``progress_notify`` is accepted like python-etcd3 accepted it and
        has no effect: the native stream carries events only.
        """
        del progress_notify
        no_put = filters is not None and etcdrpc.NOPUT in filters
        no_delete = filters is not None and etcdrpc.NODELETE in filters
        try:
            return self._call_watch(
                lambda: self._watch.watch(
                    utils.to_bytes(key),
                    range_end=None if range_end is None else utils.to_bytes(range_end),
                    start_revision=start_revision,
                    prev_kv=prev_kv,
                    no_put=no_put,
                    no_delete=no_delete,
                )
            )
        except EtcdError as exc:
            translate_error(exc)

    def watch_response(
        self, key: str | bytes, **kwargs: Any
    ) -> "tuple[Iterator[WatchResponse], Callable[[], None]]":
        """Watch a key.

        :returns: tuple of ``responses_iterator`` and ``cancel``. Use
            ``responses_iterator`` to get the watch responses, each of
            which contains a header and a list of events. Use ``cancel``
            to cancel the watch request.
        """
        core = _WatchCore(self._open_stream(key, **kwargs))
        core.start("etcd3_rpy_watch_stream_{}".format(id(core) & 0xFFFFFFFF))

        def cancel() -> None:
            core.cancel()

        return (
            watch_module._grouped(
                lambda deadline: watch_module._pull_queue(core, deadline)
            ),
            cancel,
        )

    def watch(
        self, key: str | bytes, **kwargs: Any
    ) -> "tuple[Iterator[Any], Callable[[], None]]":
        """Watch a key.

        Example usage::

            events_iterator, cancel = etcd.watch('/doot/key')
            for event in events_iterator:
                print(event)

        :returns: tuple of ``events_iterator`` and ``cancel``. Use
            ``events_iterator`` to get the events of key changes and
            ``cancel`` to cancel the watch request.
        """
        response_iterator, cancel = self.watch_response(key, **kwargs)
        return utils.response_to_event_iterator(response_iterator), cancel

    def watch_prefix_response(
        self, key_prefix: str | bytes, **kwargs: Any
    ) -> "tuple[Iterator[WatchResponse], Callable[[], None]]":
        """Watch a range of keys with a prefix."""
        kwargs["range_end"] = utils.increment_last_byte(utils.to_bytes(key_prefix))
        return self.watch_response(key_prefix, **kwargs)

    def watch_prefix(
        self, key_prefix: str | bytes, **kwargs: Any
    ) -> "tuple[Iterator[Any], Callable[[], None]]":
        """Watch a range of keys with a prefix."""
        kwargs["range_end"] = utils.increment_last_byte(utils.to_bytes(key_prefix))
        return self.watch(key_prefix, **kwargs)

    @_handle_errors
    def watch_once_response(
        self, key: str | bytes, timeout: float | None = None, **kwargs: Any
    ) -> WatchResponse:
        """Watch a key and stop after the first response.

        If the timeout was specified and the response did not arrive, the
        method raises ``WatchTimedOut``.

        :param key: key to watch
        :param timeout: (optional) timeout in seconds

        :returns: ``WatchResponse``
        """
        core = _WatchCore(self._open_stream(key, **kwargs))
        core.start("etcd3_rpy_watch_once_{}".format(id(core) & 0xFFFFFFFF))
        deadline = None if timeout is None else time.monotonic() + timeout
        try:

            def pull(limit: float | None) -> Any:
                # Absolute bounds; _pull_queue converts to a relative wait.
                bounds = [
                    bound for bound in (deadline, limit) if bound is not None
                ]
                bound = min(bounds) if bounds else None
                return watch_module._pull_queue(core, bound)

            for response in watch_module._grouped(pull):
                return response
            # The watch ended without delivering anything: for a one-shot
            # read that is the same "nothing arrived in time" outcome.
            raise WatchTimedOut()
        finally:
            core.cancel()

    def watch_once(
        self, key: str | bytes, timeout: float | None = None, **kwargs: Any
    ) -> Any:
        """Watch a key and stop after the first event.

        If the timeout was specified and the event did not arrive, the
        method raises ``WatchTimedOut``.

        :returns: ``Event``
        """
        response = self.watch_once_response(key, timeout=timeout, **kwargs)
        return response.events[0]

    def watch_prefix_once_response(
        self, key_prefix: str | bytes, timeout: float | None = None, **kwargs: Any
    ) -> WatchResponse:
        """Watch a range of keys with a prefix and stop after the first response."""
        kwargs["range_end"] = utils.increment_last_byte(utils.to_bytes(key_prefix))
        return self.watch_once_response(key_prefix, timeout=timeout, **kwargs)

    def watch_prefix_once(
        self, key_prefix: str | bytes, timeout: float | None = None, **kwargs: Any
    ) -> Any:
        """Watch a range of keys with a prefix and stop after the first event."""
        kwargs["range_end"] = utils.increment_last_byte(utils.to_bytes(key_prefix))
        return self.watch_once(key_prefix, timeout=timeout, **kwargs)

    @_handle_errors
    def add_watch_callback(
        self, key: str | bytes, callback: Callable[[Any], None], **kwargs: Any
    ) -> int:
        """Watch a key or range of keys and call a callback on every response.

        If a timeout was declared during the client initialization and
        the watch cannot be created during that time, the method raises
        a ``WatchTimedOut`` exception. A stream error — a compacted
        history or a lost connection — is delivered to the callback as an
        exception object, after which the watch ends.

        :param key: key to watch
        :param callback: callback function

        :returns: watch_id. Later it can be used for cancelling the watch.
        """
        stream = self._open_stream(key, **kwargs)
        with self._watch_lock:
            self._watch_counter += 1
            watch_id = self._watch_counter
        core = _WatchCore(stream)
        self._watches[watch_id] = core
        core.start("etcd3_rpy_watch_{}".format(watch_id))
        threading.Thread(
            name="etcd3_rpy_watch_{}_deliver".format(watch_id),
            target=watch_module._deliver,
            args=(core, callback),
            daemon=True,
        ).start()
        return watch_id

    @_handle_errors
    def add_watch_prefix_callback(
        self, key_prefix: str | bytes, callback: Callable[[Any], None], **kwargs: Any
    ) -> int:
        """Watch a prefix and call a callback on every response."""
        kwargs["range_end"] = utils.increment_last_byte(utils.to_bytes(key_prefix))
        return self.add_watch_callback(key_prefix, callback, **kwargs)

    @_handle_errors
    def cancel_watch(self, watch_id: int) -> None:
        """Stop watching a key or range of keys.

        :param watch_id: watch_id returned by ``add_watch_callback``
        """
        core = self._watches.pop(watch_id, None)
        if core is not None:
            core.cancel()

    # -- leases --------------------------------------------------------

    @_handle_errors
    def lease(self, ttl: int, lease_id: int | None = None) -> "leases_module.Lease":
        """Create a new lease.

        All keys attached to this lease will be expired and deleted if
        the lease expires. A lease can be sent keep alive messages to
        refresh the ttl. A requested ttl below etcd's minimum is raised
        to it, the way etcd answered python-etcd3.

        :param ttl: requested time to live
        :param lease_id: requested ID for the lease

        :returns: new lease
        :rtype: :class:`.Lease`
        """
        seconds = max(int(ttl), 1)  # the native grant refuses a TTL of 0
        identifier = 0 if lease_id is None else int(lease_id)
        granted = self._call(lambda: self._lease.grant(seconds, lease_id=identifier))
        return leases_module.Lease(granted.id, granted.ttl, etcd_client=self)

    @_handle_errors
    def revoke_lease(self, lease_id: int) -> None:
        """Revoke a lease.

        :param lease_id: ID of the lease to revoke.
        """
        self._call(lambda: self._lease.revoke(int(lease_id)))

    def refresh_lease(self, lease_id: int) -> "Iterator[leases_module._LeaseKeepAlive]":
        """Refresh a lease once, yielding the renewal answer.

        A lease etcd no longer knows answers with one renewal of TTL 0,
        the way python-etcd3 answered it.
        """
        identifier = int(lease_id)
        try:
            response = self._call(lambda: self._lease.refresh(identifier))
        except EtcdLeaseExpired:
            yield leases_module._LeaseKeepAlive(identifier, 0)
            return
        except EtcdError as exc:
            translate_error(exc)
        yield leases_module._LeaseKeepAlive(
            response.id, response.ttl, header=response.header
        )

    @_handle_errors
    def get_lease_info(self, lease_id: int) -> "leases_module._LeaseInfo":
        """Read the state of a lease by its identifier.

        A lease etcd no longer knows answers with a TTL of -1.
        """
        identifier = int(lease_id)
        native = self._call(lambda: self._lease.time_to_live(identifier, keys=True))
        if native is None:
            return leases_module._LeaseInfo(identifier, -1, 0, [])
        return leases_module._LeaseInfo(
            native.id, native.ttl, native.granted_ttl, native.keys, header=native.header
        )

    # -- locks ---------------------------------------------------------

    @_handle_errors
    def lock(self, name: str, ttl: int = 60) -> "locks_module.Lock":
        """Create a new lock.

        :param name: name of the lock
        :param ttl: length of time for the lock to live for in seconds.
            The lock will be released after this time elapses, unless
            refreshed
        :returns: new lock
        :rtype: :class:`.Lock`
        """
        return locks_module.Lock(name, ttl=ttl, etcd_client=self)

    # -- cluster members -----------------------------------------------

    @_handle_errors
    def add_member(self, urls: "list[str]") -> "members_module.Member":
        """Add a member into the cluster.

        :returns: new member
        :rtype: :class:`.Member`
        """
        member = self._call(lambda: self._cluster.member_add(list(urls)))
        return members_module.Member(
            member.id, member.name, member.peer_urls, member.client_urls,
            etcd_client=self,
        )

    @_handle_errors
    def remove_member(self, member_id: int) -> None:
        """Remove an existing member from the cluster.

        :param member_id: ID of the member to remove
        """
        self._call(lambda: self._cluster.member_remove(member_id))

    @_handle_errors
    def update_member(self, member_id: int, peer_urls: "list[str]") -> None:
        """Update the configuration of an existing member in the cluster.

        :param member_id: ID of the member to update
        :param peer_urls: new list of peer urls the member will use to
            communicate with the cluster
        """
        self._call(lambda: self._cluster.member_update(member_id, list(peer_urls)))

    @property
    def members(self) -> "Iterator[members_module.Member]":
        """List of all members associated with the cluster.

        The read happens on the first iteration, the way python-etcd3
        deferred it.

        :type: sequence of :class:`.Member`
        """
        try:
            native_members = self._call(self._cluster.member_list)
        except EtcdError as exc:
            translate_error(exc)
        for member in native_members:
            yield members_module.Member(
                member.id, member.name, member.peer_urls, member.client_urls,
                etcd_client=self,
            )

    # -- maintenance ---------------------------------------------------

    @_handle_errors
    def status(self) -> Status:
        """Get the status of the responding member."""
        native = self._call(self._maintenance.status)
        leader = None
        for member in self.members:
            if member.id == native.leader:
                leader = member
                break
        return Status(
            native.version, native.db_size, leader, native.raft_index, native.raft_term
        )

    @_handle_errors
    def compact(self, revision: int, physical: bool = False) -> None:
        """Compact the event history in etcd up to a given revision.

        All superseded keys with a revision less than the compaction
        revision will be removed.

        :param revision: revision for the compaction operation
        :param physical: if set to True, the request will wait until the
            compaction is physically applied to the local database
        """
        self._call(lambda: self._kv.compact(revision, physical=physical))

    @_handle_errors
    def defragment(self) -> None:
        """Defragment a member's backend database to recover storage space."""
        self._call(self._maintenance.defragment)

    @_handle_errors
    def snapshot(self, file_obj: Any) -> None:
        """Take a snapshot of the database.

        :param file_obj: a file-like object to write the database
            contents in
        """
        stream = self._call(self._maintenance.snapshot)
        for chunk in stream:
            file_obj.write(chunk)

    def _alarm_type_number(self, alarm_type: str) -> int:
        try:
            return _ALARM_TYPES[alarm_type]
        except KeyError:
            raise ValueError(
                "Unknown alarm type: {}".format(alarm_type)
            ) from None

    @_handle_errors
    def list_alarms(
        self, member_id: int = 0, alarm_type: str = "none"
    ) -> "Iterator[Alarm]":
        """List the activated alarms.

        etcd answers with every active alarm regardless of the member
        filter, the way it answered python-etcd3.

        :param member_id: accepted for compatibility, not applied by etcd
        :param alarm_type: ``none`` or ``no space``
        :returns: sequence of :class:`.Alarm`
        """
        self._alarm_type_number(alarm_type)
        for alarm in self._call(self._maintenance.alarms):
            yield Alarm(_alarm_number(alarm.alarm), alarm.member_id)

    @_handle_errors
    def disarm_alarm(self, member_id: int = 0) -> "list[Alarm]":
        """Cancel alarms.

        Without a member every active alarm is disarmed, the way the
        python-etcd3 documentation promised; with one, the alarms of
        that member are.

        :param member_id: the cluster member id to cancel alarms for;
            0 disarms every active alarm
        :returns: list of the disarmed :class:`.Alarm`
        """
        if member_id == 0:
            disarmed = self._call(self._maintenance.disarm_alarm)
        else:
            disarmed = []
            for alarm in self._call(self._maintenance.alarms):
                if alarm.member_id == member_id and alarm.alarm == "NOSPACE":
                    disarmed.extend(
                        self._call(
                            partial(self._maintenance.disarm_alarm, alarm=alarm)
                        )
                    )
        return [Alarm(_alarm_number(a.alarm), a.member_id) for a in disarmed]


def client(
    host: str = "localhost",
    port: int = 2379,
    ca_cert: str | None = None,
    cert_key: str | None = None,
    cert_cert: str | None = None,
    timeout: float | None = None,
    user: str | None = None,
    password: str | None = None,
    grpc_options: "list[tuple[str, Any]] | None" = None,
) -> Etcd3Client:
    """Return an instance of an Etcd3Client."""
    return Etcd3Client(
        host=host,
        port=port,
        ca_cert=ca_cert,
        cert_key=cert_key,
        cert_cert=cert_cert,
        timeout=timeout,
        user=user,
        password=password,
        grpc_options=grpc_options,
    )
