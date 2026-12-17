# Changelog

All notable changes to this project will be documented in this file.

The format is based on [Keep a Changelog](https://keepachangelog.com/en/1.1.0/),
and this project adheres to [Semantic Versioning](https://semver.org/spec/v2.0.0.html).

## [Unreleased]

### Added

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
  `connect`.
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
  `EtcdRequestError` with the gRPC `code`. `PutResponse` gained
  `prev_kv`, and `GetResponse`, `DeleteResponse`, `CompactionResponse`
  are new.

### Fixed

- A stream that already ended repeats its outcome on further reads
  instead of never finishing.

### Added

- Watch sub-API: streams over a key, a range or a prefix with keyword
  options `range_end`, `prefix`, `start_revision`, `prev_kv`, `no_put`
  and `no_delete`, for both clients. `watch` returns only after etcd
  confirms the watcher. A break ends the stream with
  `EtcdWatchInterrupted` carrying `resume_revision` (a subclass of
  `EtcdUnavailable`); etcd cancellations raise `EtcdWatchCancelled`, and
  compaction raises `EtcdCompacted` (a subclass of it) with
  `compact_revision`. Streams expose `revision` and `resume_revision`.
  The library never reconnects on its own.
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

- Project skeleton: Rust workspace with `core` and `bindings` crates, the
  `etcd3_rpy` Python package, a dev container, and a local quality pipeline
  (`make ci`).
