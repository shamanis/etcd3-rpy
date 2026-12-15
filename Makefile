# Single entry point for every project command. Everything runs inside the
# dev container (compose.yaml); nothing builds or tests on the host.
#
# The shared command sequences below are Make variables so that `make ci` can
# run every check in ONE container session: a nested `docker compose run`
# cannot re-mount the workspace into a sibling container.

COMPOSE := docker compose
RUN := $(COMPOSE) run --rm dev sh -c

# Supported Python versions (Python 3.12, 3.13 and 3.14).
PYS := 3.12 3.13 3.14

LINT_CMD = cargo fmt --all -- --check && cargo clippy --workspace --all-targets -- -D warnings

FORMAT_CMD = cargo fmt --all

BUILD_CMD = cargo build --workspace && maturin build -m bindings/Cargo.toml && maturin sdist -m bindings/Cargo.toml

STUBS_CMD = cargo run -q -p etcd3-rpy-bindings --bin stub_gen

TEST_CMD = set -e; cargo test --workspace; \
	ls target/wheels/*.whl >/dev/null || { echo "no wheel in target/wheels - run make build first"; exit 1; }; \
	for py in $(PYS); do \
	  echo "=== Python $$py ==="; \
	  uv venv --clear --python $$py .venv-$$py; \
	  uv pip install -q --python .venv-$$py pytest target/wheels/*.whl; \
	  .venv-$$py/bin/pytest -q -m "not integration" tests/unit; \
	  .venv-$$py/bin/pytest -q -m "not integration and not bench" tests/prototype; \
	  .venv-$$py/bin/pytest -q --doctest-modules --pyargs etcd3_rpy; \
	done

TEST_INTEGRATION_CMD = set -e; \
	ls target/wheels/*.whl >/dev/null || { echo "no wheel in target/wheels - run make build first"; exit 1; }; \
	for py in $(PYS); do \
	  echo "=== Python $$py (integration) ==="; \
	  uv venv --clear --python $$py .venv-$$py; \
	  uv pip install -q --python .venv-$$py pytest testcontainers target/wheels/*.whl; \
	  .venv-$$py/bin/pytest -q -m integration tests/prototype/integration tests/integration; \
	done

# Prototype checks in one pass on the default interpreter (3.12): gates,
# watch schemes and error classes; benchmarks are excluded. uvloop is only
# needed by the one-off uvloop experiment.
PROTO_CMD = set -e; \
	ls target/wheels/*.whl >/dev/null || { echo "no wheel in target/wheels - run make build first"; exit 1; }; \
	uv venv --clear --python 3.12 .venv; \
	uv pip install -q --python .venv pytest testcontainers uvloop target/wheels/*.whl; \
	.venv/bin/pytest -q tests/prototype -m "not bench"

# Prototype benchmarks on the default interpreter (3.12).
PROTO_BENCH_CMD = set -e; \
	ls target/wheels/*.whl >/dev/null || { echo "no wheel in target/wheels - run make build first"; exit 1; }; \
	uv venv --clear --python 3.12 .venv; \
	uv pip install -q --python .venv pytest testcontainers target/wheels/*.whl; \
	.venv/bin/pytest -q tests/prototype -m bench

# One-off experiment: build without abi3 for free-threaded CPython 3.14
# and run every functional check plus the shared-client stress with the
# GIL disabled. The image ships the 3.14t interpreter for this purpose
# only; the stress test skips itself on GIL builds.
PROTO_314T_CMD = set -e; \
	uv venv --clear --python 3.14t .venv-314t; \
	rm -rf target/wheels-314t; \
	maturin build -q --no-default-features -o target/wheels-314t -m bindings/Cargo.toml -i .venv-314t/bin/python3.14t; \
	uv pip install -q --python .venv-314t pytest testcontainers target/wheels-314t/etcd3_rpy-*cp314t*.whl; \
	PYTHON_GIL=0 .venv-314t/bin/python -c "import sys; assert sys._is_gil_enabled() is False; print(314, sys.version.split()[0], sys._is_gil_enabled())"; \
	PYTHON_GIL=0 .venv-314t/bin/pytest -q tests/prototype -m "not bench"; \
	echo "314t run done"

SEMVER_CMD = set -e; \
	BASELINE=$${SEMVER_BASE:-$$(git rev-list HEAD -- core | sed -n 2p)}; \
	if [ -z "$$BASELINE" ]; then \
	  BASELINE=HEAD; \
	  echo "semver: no previous core commit yet - comparing the tree against itself"; \
	else \
	  echo "semver: baseline $$BASELINE"; \
	fi; \
	cargo semver-checks --package etcd3-rpy-core --baseline-rev "$$(git rev-parse $$BASELINE)"

CI_CMD = set -e; \
	echo "== lint =="; $(LINT_CMD); \
	echo "== build =="; $(BUILD_CMD); \
	echo "== stubs =="; $(STUBS_CMD); \
	git diff --exit-code -- python/ && echo "stubs are up to date"; \
	echo "== mypy =="; \
	rm -rf .venv; \
	uv sync; \
	uv pip install -q --python .venv target/wheels/*.whl; \
	.venv/bin/mypy; \
	echo "== cargo and python tests =="; $(TEST_CMD); \
	echo "== integration =="; $(TEST_INTEGRATION_CMD); \
	echo "== semver =="; $(SEMVER_CMD); \
	echo "== bench compile =="; cargo bench --workspace --no-run; \
	echo "ALL CHECKS PASSED"

.PHONY: dev build test test-integration proto proto-bench proto-314t lint format stubs bench semver ci

## Open an interactive shell in the dev container.
dev:
	$(COMPOSE) run --rm dev bash

## Rust build plus sdist and wheel of the container platform.
build:
	$(RUN) '$(BUILD_CMD)'

## Cargo tests plus Python tests under every supported Python.
test:
	$(RUN) '$(TEST_CMD)'

## Integration tests against etcd in a test container.
test-integration:
	$(RUN) '$(TEST_INTEGRATION_CMD)'

## Prototype checks: lifecycle gates, watch schemes, error classes.
proto:
	$(RUN) '$(PROTO_CMD)'

## Prototype benchmarks.
proto-bench:
	$(RUN) '$(PROTO_BENCH_CMD)'

## One-off experiment: the gates on free-threaded CPython 3.14.
proto-314t:
	$(RUN) '$(PROTO_314T_CMD)'

## rustfmt check and clippy, warnings are errors.
lint:
	$(RUN) '$(LINT_CMD)'

## Format all Rust code.
format:
	$(RUN) '$(FORMAT_CMD)'

## Regenerate the committed type stubs for the native module.
stubs:
	$(RUN) '$(STUBS_CMD)'

## Run the benchmarks.
bench:
	$(RUN) 'cargo bench --workspace'

## cargo-semver-checks for the core crate.
## SEMVER_BASE=<rev> overrides the baseline; the default compares the tree
## against the previous commit that touched core/ (self, until there are two).
semver:
	$(RUN) '$(SEMVER_CMD)'

## Every check the project has, in one pass. The only quality gate until
## the repository is opened (no CI before that).
ci:
	$(RUN) '$(CI_CMD)'
