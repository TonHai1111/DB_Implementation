# The container this project's agents work in: the factory's base image plus
# the Rust toolchain. After changing this file, rebuild with:
#   factory build-image --repo <path to this project>
ARG BASE_IMAGE=mini-factory-base
FROM ${BASE_IMAGE}

# The Clang library. Building RocksDB from Rust needs it: the crate `rocksdb`
# compiles RocksDB from its C++ source with the compiler the base image has,
# and reads its C headers with Clang. Only `pli-compare` with the feature
# `rocksdb` uses it; see docs/milestone-3.md.
USER root
RUN apt-get update && apt-get install -y --no-install-recommends \
  clang libclang-dev \
  && rm -rf /var/lib/apt/lists/*
USER agent

# Installed for the "agent" user the container runs as, so cargo can write to
# its own folders. rustfmt and clippy are the formatter and the linter.
RUN curl --proto '=https' --tlsv1.2 -sSf https://sh.rustup.rs \
  | sh -s -- -y --profile minimal --component rustfmt --component clippy
ENV PATH="/home/agent/.cargo/bin:$PATH"
