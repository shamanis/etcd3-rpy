# etcd3-rpy

Async-first Python client for [etcd](https://etcd.io) with a Rust core.

- Native gRPC transport on top of [`etcd-client`](https://crates.io/crates/etcd-client)
- Async-first API with a matching synchronous client
- Type stubs included, Python 3.12+
- Compatibility shims for painless migration from `python-etcd3` and `etcd3-py` (planned)

> Early development — nothing is published yet. See [CHANGELOG.md](CHANGELOG.md)
> for progress.

## Usage

```python
import asyncio

import etcd3_rpy


async def main() -> None:
    async with await etcd3_rpy.AsyncClient.connect(["http://127.0.0.1:2379"]) as client:
        await client.kv.put(b"greeting", b"hello")
        pair = await client.kv.get(b"greeting")
        assert pair is not None
        print(pair.value)

        stream = await client.watch.watch(b"greeting")
        async with stream:
            await client.kv.put(b"greeting", b"again")
            event = await stream.__anext__()
            print(event.type, event.kv.value)


asyncio.run(main())
```

The synchronous client has the same methods without `await`, opens its own
connection on its own runtime, and closes on context exit:

```python
import etcd3_rpy

with etcd3_rpy.Client.connect(["http://127.0.0.1:2379"]) as client:
    client.kv.put(b"greeting", b"hello")
    pair = client.kv.get(b"greeting")
    assert pair is not None
    print(pair.value)
```

### What is in the package

- `AsyncClient` / `Client` — the two clients; `client.kv` holds `put(key,
  value)` and `get(key)`; `client.watch.watch(key)` streams events
- `KeyValue`, `PutResponse`, `ResponseHeader`, `Event` — the data model
- `configure(worker_threads=None, max_blocking_threads=None)` — async
  runtime tuning, only before the first operation

Keys and values are raw `bytes`, exactly as etcd stores them.

### Errors

Every error derives from `EtcdError`, so one handler catches anything the
library can raise. Branch by class, and by `code` for the status errors:

| Exception | Base classes | When |
| --- | --- | --- |
| `EtcdUnavailable` | `EtcdError` | etcd is not reachable over the network |
| `EtcdAuthFailed` | `EtcdStatusError` | credentials rejected, permission denied |
| `EtcdRequestError` | `EtcdStatusError` | etcd refused the request; `code` and `message` carry the gRPC status |
| `EtcdServerError` | `EtcdStatusError` | etcd failed on its own side |
| `EtcdInvalidArgument` | `EtcdError`, `ValueError` | a bad argument was passed to the call |
| `EtcdRuntimeError` | `EtcdError`, `RuntimeError` | the library's own state: forked child, closed client |
| `RustPanic` | `Exception` | a bug in the library: please report it |

Status codes are gRPC code name strings, e.g. `err.code == "RESOURCE_EXHAUSTED"`.

### Two things to know

- **`connect` is lazy.** No traffic happens until the first operation; a
  dead etcd shows up as `EtcdUnavailable` there, and the same client keeps
  working once etcd is back.
- **Fork is not supported.** A process created by `fork` after a client or
  the runtime was initialized cannot use them: operations raise
  `EtcdRuntimeError` instead of hanging. Create fresh clients in the child.

## Status

- KV: `put` and point `get`; watch: one key per stream.
- Ranged reads, transactions, lease, auth, cluster and maintenance APIs,
  and the compatibility shims land step by step; see the changelog.
- Supported versions: Python 3.12, 3.13, 3.14; etcd 3.5.

## Development

All development happens inside a dev container. The only host requirements
are Docker and `make`: the Rust toolchain (pinned), Python 3.12, 3.13 and
3.14, `uv`, `maturin` and the `docker` CLI all live in the image
([Dockerfile](Dockerfile)).

- VS Code: "Reopen in Container" (see [.devcontainer](.devcontainer)).
- Anywhere else: `make dev` — a shell in the same container via `docker compose`.

Every `make` target runs inside that container:

| Target | What it does |
| --- | --- |
| `make dev` | interactive shell |
| `make build` | Rust build, sdist and wheel of the container platform |
| `make test` | cargo tests plus Python tests on 3.12, 3.13 and 3.14 (unit, lifecycle, doctest) |
| `make test-integration` | integration and lifecycle tests against etcd 3.5 in a test container (needs Docker) |
| `make lint` | rustfmt check and clippy, warnings are errors |
| `make format` | format all Rust code |
| `make stubs` | regenerate the committed type stubs for the native module |
| `make bench` | run the benchmarks |
| `make semver` | cargo-semver-checks for the core crate |
| `make ci` | every check above in one pass |

### Supported versions

- Python: 3.12, 3.13, 3.14 (full test matrix).
- etcd: 3.5 (integration tests pin the latest 3.5 patch release).

### Quality gates

There is no CI yet: the repository is private, and CI, branch protection and
required checks are planned for when it is opened. Until then `make ci` is
the single quality gate — run it before opening a pull request, and merge
only after a green run.
