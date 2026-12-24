# Changelog

All notable changes to this project will be documented in this file.

The format is based on [Keep a Changelog](https://keepachangelog.com/en/1.1.0/),
and this project adheres to [Semantic Versioning](https://semver.org/spec/v2.0.0.html).

## [Unreleased]

Nothing yet.

## [0.2.0] - 2026-12-24

### Fixed

- Watch creation can no longer hang forever when etcd accepts the
  stream but never answers: the confirmation wait is bounded (30 s) and
  ends with `EtcdUnavailable` (`ConnectionFailedError` in the
  `etcd3-py` shim, where the retry loop treats it as any other
  connection failure).

### Added

- Support for etcd 3.6 and 3.7 alongside 3.5. The library speaks the
  same gRPC protocol to every supported line; the few refusal codes and
  messages that differ between the lines are documented in the README
  ("etcd version differences"). The full integration suite now runs
  against every supported line in CI: Python 3.12–3.14 against etcd 3.5,
  etcd 3.6 and 3.7 on Python 3.12. Locally, the test image is pinned in
  `tests/_etcd.py` (latest patch per line) and can be overridden with
  the `ETCD_IMAGE` variable.

## [0.1.0] - 2026-12-22

The first release: an async-first Python client for etcd with a Rust
core, the native API on both clients, and two compatibility layers for
the older Python libraries.

### Added

- Async client (`AsyncClient`) and synchronous client (`Client`) with
  `put` and point `get` on the KV sub-API, and a watch stream on one key.
- Typed error hierarchy rooted at `EtcdError`: network, authentication,
  request-rejection and server failures as separate classes; status errors
  carry the gRPC `code` and `message`. Bad arguments raise
  `EtcdInvalidArgument` (a `ValueError`); the library's own state raises
  `EtcdRuntimeError` (a `RuntimeError`).
- `configure(worker_threads=None, max_blocking_threads=None)` to tune the
  async runtime before the first operation.
- Operations after `fork` raise instead of hanging; create fresh clients
  in the child.
- Watch sub-API: streams over a key, a range or a prefix with keyword
  options `range_end`, `prefix`, `start_revision`, `prev_kv`, `no_put`
  and `no_delete`, for both clients. `watch` returns only after etcd
  confirms the watcher. A break ends the stream with
  `EtcdWatchInterrupted` carrying `resume_revision` (a subclass of
  `EtcdUnavailable`); etcd cancellations raise `EtcdWatchCancelled`, and
  compaction raises `EtcdCompacted` (a subclass of it) with
  `compact_revision`. Streams expose `revision` and `resume_revision`.
  The library never reconnects on its own.
- KV sub-API for both clients: `put` with keyword options `lease`,
  `prev_kv`, `ignore_value` and `ignore_lease`; point `get` with
  `revision` and `serializable`; `get_range` over a key, a range or a
  prefix with `limit`, `revision`, sorting (`sort_order`, `sort_target`),
  `serializable`, `keys_only`, `count_only` and the
  `min`/`max` mod/create revision filters — the response carries `kvs`,
  `count` and `more`; `delete` with the same selectors and `prev_kv`;
  `compact` with `physical`. `prefix_range_end(prefix)` returns the end
  of a prefix's range for paging. Bad arguments raise
  `EtcdInvalidArgument` before anything is sent; refusals of etcd — a
  missing lease, a compacted or future revision — raise
  `EtcdRequestError` with the gRPC `code`. `PutResponse` carries
  `prev_kv`; `GetResponse`, `DeleteResponse` and `CompactionResponse`
  carry the answers of the remaining operations.
- Transactions on both clients: `kv.txn(*, compare=(), success=(),
  failure=())` applies one branch atomically, chosen by the conjunction
  of its compares. `Compare.value`/`version`/`create_revision`/
  `mod_revision`/`lease` build comparisons with `"EQUAL"`/
  `"NOT_EQUAL"`/`"GREATER"`/`"LESS"` and an optional `range_end`
  covering every key of the range; `TxnOp.put`/`get`/`delete` carry the
  same options as the top-level operations, and `TxnOp.txn` nests, at
  most 32 levels. `TxnResponse` carries `succeeded`, the
  whole-transaction `header` and `responses` — the answers of the
  executed branch as the same classes the top-level operations return.
  When one operation of the branch cannot run, etcd rejects the whole
  transaction: `EtcdRequestError` with the gRPC code and nothing
  applied. Bad compares and operations raise `EtcdInvalidArgument`
  where they are built.
- Leases on both clients: `client.lease.grant(ttl, *, lease_id=0)`
  returns the identifier etcd chose (its `ttl` is never below the server
  minimum), `revoke(id)` deletes every attached key, `time_to_live(id,
  *, keys=False)` answers the remaining and granted TTL with the
  attached keys — or `None` when the lease is gone — and `leases()`
  lists the identifiers alive on etcd. `refresh(id)` renews once.
  `keep_alive(id, *, interval=None)` returns a renewal stream after etcd
  confirmed a renewal; a Rust task renews every `interval` seconds (a
  third of the TTL by default) without touching Python, on both clients.
  The stream is stopped by `aclose()`/`close()`, a context manager or
  dropping the last reference; a lost lease ends it with
  `EtcdLeaseExpired`, a lost connection with `EtcdUnavailable` — the
  library never resumes on its own.
- `EtcdLeaseExpired`, a subclass of `EtcdRequestError` with the code
  `NOT_FOUND`, raised wherever etcd reports the lease as gone: `put`,
  transaction operations and `revoke` with a missing lease, and the
  outcome of `refresh` and `keep_alive`.
- Authentication on both clients: `connect` accepts `user=` and
  `password=` and performs the single `Authenticate` RPC itself — a
  rejected password is `EtcdAuthFailed` right in `connect`, while
  credential-less clients stay lazy. The token is never exposed; the
  library attaches it to every request and, when etcd stops accepting it
  (expired after an idle period, lost in a server restart or an
  auth toggle, stale after an access-store change in the JWT mode),
  re-authenticates with the stored credentials and retries the operation
  once — unary calls, stream openings and the renewal stream alike. The
  renewal stream reopens itself the same way and ends with
  `EtcdAuthFailed` only when the credentials no longer work, the right to
  renew was revoked or the client is closed.
- The `auth` sub-API on both clients: `enable()`/`disable()` for
  authentication itself, `user_add`/`user_get`/`user_list`/
  `user_delete`/`user_change_password`/`user_grant_role`/
  `user_revoke_role` for users, `role_add`/`role_get`/`role_list`/
  `role_delete` for roles, and `role_grant_permission`/
  `role_revoke_permission` with the read-style selectors (`range_end`,
  `prefix`). Header-only operations return `AuthResponse`; `user_get`
  returns `UserGetResponse` with `roles`; `role_get` returns
  `RoleGetResponse` with stored `Permission` entries (`perm_type` as
  `"READ"`/`"WRITE"`/`"READWRITE"` — or the decimal number a third-party
  client stored — plus `key` and `range_end`). Refusals of etcd — a
  duplicate user, a missing role, the `root` protections — are
  `EtcdRequestError`; management without the `root` role is
  `EtcdAuthFailed` `PERMISSION_DENIED`.
- A `__notes__` hint on the credential-less client's
  `EtcdAuthFailed` "user name is empty": pass `user` and `password` to
  `connect`, or connect with a client certificate whose CN names an
  etcd user.
- TLS on both clients: an `https://` endpoint connects over TLS; the
  scheme of every endpoint decides its transport, so TLS arguments
  (`ca_cert`, `cert`, `key`, `server_name`) require `https://` addresses
  and `https://` never shares a list with plaintext ones. The server
  certificate is always verified — against `ca_cert` when given, against
  the system trust store otherwise, and against the endpoint address or
  `server_name`; there is no way to turn the verification off. The files
  are read and checked once, in `connect`: a missing or non-PEM file, a
  certificate without its key (and vice versa), a key that does not
  match the certificate, an empty `server_name` and TLS arguments on a
  plaintext address raise `EtcdInvalidArgument` before anything touches
  the network. A failed handshake raises `EtcdUnavailable` with the
  cause in the message (`UnknownIssuer`, `certificate not valid for
  name ...`, `certificate expired`, `tls handshake eof`,
  `received fatal alert: CertificateRequired` / `UnknownCA`). TLS runs
  on rustls inside the wheel — no OpenSSL, and the system roots are
  read at runtime.
- Certificate login: on a cluster that checks client certificates, a
  client connected with `cert` and `key` but no credentials acts as the
  etcd user named by the certificate's CN — no `Authenticate`, no
  token, so nothing expires for it. The user it logs in as is created
  without a password: `auth.user_add(name)` takes `password=None`
  and creates a certificate-only user (a password login is refused for
  it for good, and `user_change_password` does not change that, as etcd
  decides). Passing credentials together with a certificate connects
  as the credentials' user — etcd reads the token first.
- The `cluster` sub-API on both clients: `member_list`, `member_add`
  (`learner=True` for a member without a vote), `member_remove`,
  `member_update` and `member_promote`. A registered member is started by
  the caller against the peer URLs `member_add` returned; a removed
  member's process exits on its own. The addresses passed to `connect`
  never change by themselves.
- The `maintenance` sub-API on both clients: `status` (version, database
  sizes, leader, raft progress, alarms, the learner flag), `defragment`,
  `snapshot` as a stream of chunks that forms the database file the etcd
  tools accept, `hash_kv` (the hash of the keys up to a revision with the
  compaction boundary), `alarms`, `disarm_alarm` (one alarm, or every
  active one by one — etcd silently ignores "all members, all types"),
  and `move_leader`, which finds the leader among the `connect`
  addresses itself.
- Per-member addressing: `status`, `defragment`, `snapshot` and
  `hash_kv` take a keyword-only `endpoint` — one of the addresses passed
  to `connect`; without it a member chosen by the connection answers.
- `Member`, `Status`, `HashKVResponse`, `Alarm` and the snapshot streams
  (`AsyncSnapshotStream` / `SnapshotStream`) in the package exports and
  the type stubs.
- The `etcd3_rpy.compat.python_etcd3` compatibility layer: code written
  for python-etcd3 0.12.0 changes only its import lines (`import etcd3`
  becomes `from etcd3_rpy.compat import python_etcd3 as etcd3`; the
  module names `client`, `transactions`, `locks`, `leases`, `members`,
  `events`, `exceptions`, `utils`, `etcdrpc` and `watch` are all in
  place). The layer runs on the synchronous client: tuple reads with
  `KVMetadata`, the read options upstream accepted but ignored, writes
  and deletes in the upstream shapes, transactions with comparison
  operators and nested transactions, the three watch forms with the
  per-revision responses, `Lease` and `Lock` (upstream's algorithm,
  without tenacity), members, status, defragmentation, snapshots and
  alarms, and exception classes that carry their native counterparts as
  base classes. The client's `timeout` bounds every blocking operation;
  deliberate differences from python-etcd3 are listed in the README's
  migration table.
- The `etcd3_rpy.compat.etcd3_py` compatibility layer: code written for
  etcd3-py 0.1.6 changes only its import line (`import etcd3` becomes
  `from etcd3_rpy.compat import etcd3_py as etcd3`; the module tree —
  `baseclient`, `client`, `aio_client`, `models`, `errors`, `apis`,
  `stateful`, `utils` — is in place, with `apis` composed into the
  clients as the upstream mixins were). The synchronous `Client` runs on
  the synchronous client and the asynchronous `AioClient` on the async
  one. The answers are the gateway-shaped models — classes named after
  the swagger definitions with attributes by the gateway names and `in`
  over the fields the server sent — and the forty-two `Err*` classes
  carry their native counterparts as base classes. The `Txn`, `Watcher`,
  `Lease` and `Lock` utilities keep their upstream forms; the `Watcher`
  reconnection survives etcd being down for up to `max_retries`
  attempts. UTF-8 values, credentials at construction, a working
  `role_revoke_permission`, and the deliberate differences from etcd3-py
  are listed in the README's migration section.

### Changed

- The async closing forms resolve to `None`:
  `await client.close()`, `await stream.aclose()` (watch and keep-alive
  streams) and leaving `async with` answer `None`, so an exception
  raised inside `async with` propagates to the caller instead of being
  suppressed.
- A maintenance call refused without the `root` role (`UNKNOWN` "auth:
  permission denied") or without an identity (`UNKNOWN` "auth: user name
  is empty") raises `EtcdAuthFailed` with the code `UNKNOWN`. The
  no-identity refusal carries the connect hint, like its data-call twin.
- A member being removed answers `UNKNOWN` "raft: stopped" while its
  process shuts down; the client raises `EtcdUnavailable` for it.

### Fixed

- A stream that already ended repeats its outcome on further reads.
