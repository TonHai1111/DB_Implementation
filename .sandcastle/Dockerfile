# The container this project's agents work in: the factory's base image plus
# the Rust toolchain. After changing this file, rebuild with:
#   factory build-image --repo <path to this project>
ARG BASE_IMAGE=mini-factory-base
FROM ${BASE_IMAGE}

# Installed for the "agent" user the container runs as, so cargo can write to
# its own folders. rustfmt and clippy are the formatter and the linter.
RUN curl --proto '=https' --tlsv1.2 -sSf https://sh.rustup.rs \
  | sh -s -- -y --profile minimal --component rustfmt --component clippy
ENV PATH="/home/agent/.cargo/bin:$PATH"
