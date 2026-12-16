# Dev image for etcd3-rpy: everything the project needs, nothing else.
# Nothing on this list is left floating; bump versions deliberately:
#   - Rust 1.100.1 matches rust-toolchain.toml
#   - uv 0.13.15, maturin 1.16.0, cargo-semver-checks 0.52.0
#   - docker CLI 29.10.1 (static binary; the host engine version)
#   - Python 3.12, 3.13, 3.14 are the supported interpreters (uv-managed)
#   - protobuf-compiler and libprotobuf-dev provide protoc and the well-known
#     .proto includes for etcd-client's build script
FROM rust:1.100.1-bookworm

ARG TARGETARCH
ARG DOCKER_CLI_VERSION=29.10.1
ARG SEMVER_CHECKS_VERSION=0.52.0

RUN apt-get update \
 && apt-get install -y --no-install-recommends curl ca-certificates xz-utils \
      protobuf-compiler libprotobuf-dev \
 && rm -rf /var/lib/apt/lists/*

# rustfmt and clippy are required by `make lint`; the base image ships a full
# profile, the components are added explicitly so the image does not depend
# on which profile the base tag happens to use.
RUN rustup component add rustfmt clippy

# uv: single pinned binary from the official image.
COPY --from=ghcr.io/astral-sh/uv:0.13.15 /uv /uvx /usr/local/bin/

# uv-managed Python interpreters and maturin (as a uv tool).
ENV UV_PYTHON_INSTALL_DIR=/opt/uv/python \
    UV_TOOL_DIR=/opt/uv/tools \
    UV_TOOL_BIN_DIR=/usr/local/bin \
    UV_LINK_MODE=copy
RUN uv python install 3.12 3.13 3.14 \
 && uv tool install maturin==1.16.0 \
 && case "$TARGETARCH" in \
      arm64) UV_TRIPLE=aarch64 ;; \
      amd64) UV_TRIPLE=x86_64 ;; \
      *) echo "unsupported TARGETARCH: $TARGETARCH" >&2; exit 1 ;; \
    esac \
 && ln -s "cpython-3.12-linux-${UV_TRIPLE}-gnu" /opt/uv/python/default

# Point PyO3 at the uv-managed Python 3.12: test binaries and the stub
# generator build the library WITHOUT the extension-module feature, so they
# link libpython instead of leaving its symbols to the interpreter process.
# The maturin wheel itself enables extension-module (pyproject.toml) and
# never needs these.
ENV PYO3_PYTHON=/opt/uv/python/default/bin/python3.12 \
    LD_LIBRARY_PATH=/opt/uv/python/default/lib

# Docker CLI only (socket is mounted from the host at run time); static build
# for the image architecture.
RUN case "$TARGETARCH" in \
      arm64) DOCKER_ARCH=aarch64 ;; \
      amd64) DOCKER_ARCH=x86_64 ;; \
      *) echo "unsupported TARGETARCH: $TARGETARCH" >&2; exit 1 ;; \
    esac \
 && curl -fsSL "https://download.docker.com/linux/static/stable/${DOCKER_ARCH}/docker-${DOCKER_CLI_VERSION}.tgz" -o /tmp/docker.tgz \
 && tar -xzf /tmp/docker.tgz -C /tmp \
 && mv /tmp/docker/docker /usr/local/bin/docker \
 && rm -rf /tmp/docker /tmp/docker.tgz

# cargo-semver-checks: prebuilt release binary, faster than compiling in-image.
RUN case "$TARGETARCH" in \
      arm64) TARGET_TRIPLE=aarch64-unknown-linux-gnu ;; \
      amd64) TARGET_TRIPLE=x86_64-unknown-linux-gnu ;; \
      *) echo "unsupported TARGETARCH: $TARGETARCH" >&2; exit 1 ;; \
    esac \
 && curl -fsSL "https://github.com/obi1kenobi/cargo-semver-checks/releases/download/v${SEMVER_CHECKS_VERSION}/cargo-semver-checks-${TARGET_TRIPLE}.tar.gz" -o /tmp/semver.tgz \
 && mkdir /tmp/semver \
 && tar -xzf /tmp/semver.tgz -C /tmp/semver \
 && install -m 0755 /tmp/semver/cargo-semver-checks /usr/local/bin/cargo-semver-checks \
 && rm -rf /tmp/semver /tmp/semver.tgz

ENV CARGO_TERM_COLOR=always
WORKDIR /workspaces
