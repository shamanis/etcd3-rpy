# etcd3-rpy

Async-first Python client for [etcd](https://etcd.io) with a Rust core.

- Native gRPC transport on top of [`etcd-client`](https://crates.io/crates/etcd-client)
- Async-first API with a matching synchronous client
- Type stubs included, Python 3.12+
- Compatibility shims for painless migration from `python-etcd3` and `etcd3-py`

> Early development — nothing is published yet. See [CHANGELOG.md](CHANGELOG.md)
> for progress.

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
| `make test` | cargo tests plus Python tests on 3.12, 3.13 and 3.14 (unit and doctest) |
| `make test-integration` | integration tests against etcd 3.5 in a test container (needs Docker) |
| `make proto` | prototype checks: lifecycle gates, watch schemes, error classes |
| `make proto-bench` | prototype benchmarks (bridge crossings, watch schemes, sync scaling) |
| `make proto-314t` | one-off experiment: the gates on free-threaded CPython 3.14 |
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
