# Changelog

All notable changes to this project will be documented in this file.

The format is based on [Keep a Changelog](https://keepachangelog.com/en/1.1.0/),
and this project adheres to [Semantic Versioning](https://semver.org/spec/v2.0.0.html).

## [Unreleased]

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

- Project skeleton: Rust workspace with `core` and `bindings` crates, the
  `etcd3_rpy` Python package, a dev container, and a local quality pipeline
  (`make ci`).
