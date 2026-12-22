"""The base of the old client: arguments, the native client, errors.

Every method of the layer runs through :meth:`_run`, which the two
client classes provide (a blocking call with a deadline for
:class:`~.client.Client`, a coroutine for
:class:`~.aio_client.AioClient`). The base holds the argument handling
of upstream's constructor, the lazy native connection, the identity
switching of :meth:`auth` and the translation of native errors into
the ``Err*`` classes.
"""

import time
from typing import Any

from etcd3_rpy.exceptions import (
    EtcdAuthFailed,
    EtcdError,
    EtcdInvalidArgument,
    EtcdLeaseExpired,
    EtcdRuntimeError,
    EtcdServerError,
    EtcdStatusError,
    EtcdUnavailable,
)

from ._sync import call as _deadline_call
from .errors import ConnectionFailedError, Etcd3Exception, ErrLeaseNotFound
from .errors.go_etcd_rpctypes_error import errStringToClientError, unknown_error_class
from .errors.go_grpc_codes import GRPCCode
from .errors.go_grpc_gateway_errors import HTTPStatusFromCode

__all__ = ["BaseClient"]

# The gRPC code names the bridge reports, back to their numbers.
_CODE_NUMBERS = {
    "CANCELLED": 1,
    "UNKNOWN": 2,
    "INVALID_ARGUMENT": 3,
    "DEADLINE_EXCEEDED": 4,
    "NOT_FOUND": 5,
    "ALREADY_EXISTS": 6,
    "PERMISSION_DENIED": 7,
    "RESOURCE_EXHAUSTED": 8,
    "FAILED_PRECONDITION": 9,
    "ABORTED": 10,
    "OUT_OF_RANGE": 11,
    "UNIMPLEMENTED": 12,
    "INTERNAL": 13,
    "UNAVAILABLE": 14,
    "DATA_LOSS": 15,
    "UNAUTHENTICATED": 16,
}


def _code_number(code: "str | None") -> int:
    return _CODE_NUMBERS.get(code or "", GRPCCode.Unknown)


class BaseClient(object):
    """The client the two old forms share; compose it with the API mixins."""

    def __init__(
        self,
        host: str = "127.0.0.1",
        port: int = 2379,
        protocol: "str | None" = None,
        cert: Any = None,
        verify: Any = True,
        timeout: "float | None" = None,
        headers: "dict[str, str] | None" = None,
        user_agent: "str | None" = None,
        pool_size: "int | None" = None,
        max_retries: int = 0,
        username: "str | None" = None,
        password: "str | None" = None,
        token: "str | None" = None,
        server_version: str = "3.3.0",
        cluster_version: str = "3.3.0",
    ) -> None:
        if token is not None:
            raise ValueError(
                "token= is not accepted: the token is kept and renewed inside "
                "the bridge; pass username= and password= instead"
            )
        if cert is not None and not isinstance(cert, (str, bytes, tuple, list)):
            raise TypeError("cert must be a path or a (cert, key) pair")
        if isinstance(cert, (tuple, list)):
            if len(cert) != 2:
                raise ValueError("cert must be a (cert, key) pair")
            self.cert: "tuple[str, str] | None" = (str(cert[0]), str(cert[1]))
        elif cert is not None:
            raise ValueError("cert must be a (cert, key) pair for a client certificate")
        else:
            self.cert = None
        if isinstance(verify, str):
            self.verify: Any = verify
        else:
            # The bridge always verifies the server certificate; the
            # flag cannot turn the check off.
            self.verify = True
        self.host = str(host)
        self.port = int(port)
        self.protocol = str(protocol) if protocol else ("https" if self.cert else "http")
        self.baseurl = "%s://%s:%d" % (self.protocol, self.host, self.port)
        self.api_prefix = "/v3"
        self.api_spec = None
        self.timeout = timeout
        self.headers = headers
        self.user_agent = user_agent
        self.pool_size = pool_size
        self.max_retries = max_retries
        self.server_version = str(server_version)
        self.cluster_version = str(cluster_version)
        self.username = username
        self.password = password
        self.token: "str | None" = None
        self._closed = False
        self._retired: "list[Any]" = []
        try:
            self._native_client = self._new_native_client(username, password)
        except EtcdError as exc:
            self._translate(exc)
        self.token = "authenticated" if username is not None else None

    # -- the native client ------------------------------------------------

    def _connect_kwargs(self, username: "str | None", password: "str | None") -> "dict[str, Any]":
        kwargs: "dict[str, Any]" = {}
        if username is not None and password is not None:
            kwargs["user"] = username
            kwargs["password"] = password
        if self.cert is not None:
            kwargs["cert"] = self.cert[0]
            kwargs["key"] = self.cert[1]
        if isinstance(self.verify, str):
            kwargs["ca_cert"] = self.verify
        return kwargs

    def _new_native_client(self, username: "str | None" = None, password: "str | None" = None) -> Any:
        import etcd3_rpy

        return etcd3_rpy.Client.connect([self.baseurl], **self._connect_kwargs(username, password))

    def _client(self) -> Any:
        if self._closed:
            raise EtcdRuntimeError("the client is closed")
        return self._native_client

    # -- the error translation --------------------------------------------

    def _translate(self, exc: Exception) -> "Etcd3Exception":
        """Raise the layer's exception for one native error."""
        if isinstance(exc, Etcd3Exception):
            raise exc
        if isinstance(exc, EtcdUnavailable):
            raise ConnectionFailedError() from exc
        if isinstance(exc, EtcdRuntimeError):
            raise exc  # a closed client: the native name is the story
        if isinstance(exc, EtcdInvalidArgument):
            raise exc  # the bridge's own argument check
        if isinstance(exc, EtcdLeaseExpired):
            raise ErrLeaseNotFound() from exc
        if isinstance(exc, EtcdStatusError):
            code = _code_number(exc.code)
            status = HTTPStatusFromCode(code)
            table = errStringToClientError
            if exc.message in table:
                raise table[exc.message](exc.message, code, status) from exc
            native: "type[Exception]" = type(exc)
            cls = unknown_error_class(native)
            raise cls(exc.message, code, status) from exc
        if isinstance(exc, EtcdError):
            raise Etcd3Exception(str(exc)) from exc
        raise exc

    # -- the transport hooks the two clients provide ------------------------

    def _run(self, fn: Any) -> Any:
        """Run one native operation against the client deadline."""
        try:
            return _deadline_call(self.timeout, lambda: fn(self._client()))
        except Etcd3Exception:
            raise
        except EtcdError as exc:
            self._translate(exc)

    def _run_decode(self, fn: Any, build: Any) -> Any:
        """Run one native operation and decode its answer."""
        return build(self._run(fn))

    def _run_with_header(self, fn: Any, build: Any) -> Any:
        """Run one native operation and build its model with a header.

        The bridge's answers for the lease, cluster, auth and alarm
        operations carry no header of their own, so ``build`` gets the
        header of a status read made right before the call.
        """
        header = self._refresh_header()
        return build(self._run(fn), header)

    def _refresh_header(self) -> "dict[str, Any]":
        """The header for an answer the bridge carries none of."""
        from ._convert import decode_header

        status = self._run(lambda nc: nc.maintenance.status())
        header = decode_header(status.header) or {}
        return header

    # -- identity ----------------------------------------------------------

    def _reconnect(self, username: "str | None", password: "str | None") -> None:
        """Switch the identity: connect a new native client with the
        given credentials and retire the old one (its streams keep it)."""
        if username is None and password is None:
            username, password = self.username, self.password
        fresh = self._new_native_client(username, password)
        self._retire(self._native_client)
        self._native_client = fresh
        self.username = username
        self.password = password
        self.token = "authenticated" if username is not None else None

    def _retire(self, native: Any) -> None:
        if native is not None:
            self._retired.append(native)

    def auth(self, username: "str | None" = None, password: "str | None" = None) -> None:
        """Authenticate as the given user, or as the constructor's one.

        The ``token`` attribute holds a marker afterwards, not a token:
        the real one stays inside the bridge, which renews it. A
        refused identity raises ``ErrAuthFailed`` and leaves the old
        one in place.
        """
        if (self.username, self.password) == (username, password):
            return
        try:
            self._reconnect(username, password)
        except EtcdAuthFailed as exc:
            self._translate(exc)

    def close(self) -> None:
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
                client.close()
            except Exception:  # noqa: BLE001 - already gone
                pass

    def __enter__(self) -> "BaseClient":
        return self

    def __exit__(self, exc_type: Any, exc_val: Any, exc_tb: Any) -> None:
        self.close()

    # -- the utility factories, as upstream's ------------------------------

    def Txn(self, compare: Any = None, success: Any = None, failure: Any = None) -> Any:
        """A transaction builder over :meth:`txn`."""
        from .stateful.transaction import Txn

        return Txn(self, compare=compare, success=success, failure=failure)

    def Lease(self, ttl: int, ID: int = 0, new: bool = True) -> Any:
        """A lease utility: grant, keep-alive, revoke."""
        from .stateful.lease import Lease

        return Lease(self, ttl, ID=ID, new=new)

    def Watcher(self, **kwargs: Any) -> Any:
        """A watcher utility: callbacks, filters, reconnection."""
        from .stateful.watch import Watcher

        return Watcher(self, **kwargs)

    def Lock(
        self,
        lock_name: str,
        lock_ttl: int = 60,
        reentrant: Any = None,
        lock_prefix: str = "_locks",
    ) -> Any:
        """A distributed lock over the key-value store."""
        from .stateful.lock import Lock

        return Lock(self, lock_name, lock_ttl=lock_ttl, reentrant=reentrant, lock_prefix=lock_prefix)
