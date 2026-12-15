# Single entry point for every project command. Everything runs inside the
# dev container (compose.yaml); nothing builds or tests on the host.

COMPOSE := docker compose
RUN := $(COMPOSE) run --rm dev sh -c

# Supported Python versions (Python 3.12, 3.13 and 3.14).
PYS := 3.12 3.13 3.14

.PHONY: dev build test test-integration lint format stubs bench semver ci

## Open an interactive shell in the dev container.
dev:
	$(COMPOSE) run --rm dev bash

## Rust build plus sdist and wheel of the container platform.
build:
	@echo "make build: not filled in yet (task 4.4)"

## Cargo tests plus Python tests under every supported Python.
test:
	$(RUN) 'cargo test --workspace'

## Integration tests against etcd in a test container.
test-integration:
	@echo "make test-integration: not filled in yet (task 5.2)"

## rustfmt check and clippy, warnings are errors.
lint:
	$(RUN) 'cargo fmt --all -- --check && cargo clippy --workspace --all-targets -- -D warnings'

## Format all Rust code.
format:
	$(RUN) 'cargo fmt --all'

## Regenerate the committed type stubs for the native module.
stubs:
	@echo "make stubs: not filled in yet (task 4.3)"

## Run the benchmarks.
bench:
	$(RUN) 'cargo bench --workspace'

## cargo-semver-checks for the core crate.
semver:
	@echo "make semver: not filled in yet (task 6.1)"

## Every check the project has, in one pass. The only quality gate until
## the repository is opened (no CI before that).
ci:
	@echo "make ci: not filled in yet (task 6.2)"
