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
	$(RUN) 'set -e; cargo build --workspace; maturin build -m bindings/Cargo.toml; maturin sdist -m bindings/Cargo.toml; ls -lh target/wheels'

## Cargo tests plus Python tests under every supported Python.
test:
	$(RUN) 'set -e; \
	  cargo test --workspace; \
	  ls target/wheels/*.whl >/dev/null || { echo "no wheel in target/wheels - run make build first"; exit 1; }; \
	  for py in $(PYS); do \
	    echo "=== Python $$py ==="; \
	    uv venv --clear --python $$py .venv-$$py; \
	    uv pip install -q --python .venv-$$py pytest target/wheels/*.whl; \
	    .venv-$$py/bin/pytest -q -m "not integration" tests/unit; \
	    .venv-$$py/bin/pytest -q --doctest-modules --pyargs etcd3_rpy; \
	  done'

## Integration tests against etcd in a test container.
test-integration:
	$(RUN) 'set -e; \
	  ls target/wheels/*.whl >/dev/null || { echo "no wheel in target/wheels - run make build first"; exit 1; }; \
	  for py in $(PYS); do \
	    echo "=== Python $$py (integration) ==="; \
	    uv venv --clear --python $$py .venv-$$py; \
	    uv pip install -q --python .venv-$$py pytest testcontainers target/wheels/*.whl; \
	    .venv-$$py/bin/pytest -q -m integration tests/integration; \
	  done'

## rustfmt check and clippy, warnings are errors.
lint:
	$(RUN) 'cargo fmt --all -- --check && cargo clippy --workspace --all-targets -- -D warnings'

## Format all Rust code.
format:
	$(RUN) 'cargo fmt --all'

## Regenerate the committed type stubs for the native module.
stubs:
	$(RUN) 'cargo run -p etcd3-rpy-bindings --bin stub_gen'

## Run the benchmarks.
bench:
	$(RUN) 'cargo bench --workspace'

## cargo-semver-checks for the core crate.
## SEMVER_BASE=<rev> overrides the baseline; the default compares the tree
## against the previous commit that touched core/ (self, until there are two).
semver:
	$(RUN) 'set -e; \
	  BASELINE=$${SEMVER_BASE:-$$(git rev-list HEAD -- core | sed -n 2p)}; \
	  if [ -z "$$BASELINE" ]; then \
	    BASELINE=HEAD; \
	    echo "semver: no previous core commit yet - comparing the tree against itself"; \
	  else \
	    echo "semver: baseline $$BASELINE"; \
	  fi; \
	  cargo semver-checks --package etcd3-rpy-core --baseline-rev $$BASELINE'

## Every check the project has, in one pass. The only quality gate until
## the repository is opened (no CI before that).
ci:
	$(RUN) 'set -e; \
	  echo "== lint =="; make lint; \
	  echo "== build =="; make build; \
	  echo "== stubs =="; make stubs; \
	  git diff --exit-code -- python/ && echo "stubs are up to date"; \
	  echo "== mypy =="; \
	  uv sync; \
	  uv pip install -q --python .venv target/wheels/*.whl; \
	  .venv/bin/mypy; \
	  echo "== cargo and python tests =="; make test; \
	  echo "== integration =="; make test-integration; \
	  echo "== semver =="; make semver; \
	  echo "== bench compile =="; cargo bench --workspace --no-run; \
	  echo "ALL CHECKS PASSED"'
