# Changelog

All notable changes to this project will be documented in this file.

The format is based on [Keep a Changelog](https://keepachangelog.com/en/1.1.0/),
and this project adheres to [Semantic Versioning](https://semver.org/spec/v2.0.0.html).

## [Unreleased]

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
