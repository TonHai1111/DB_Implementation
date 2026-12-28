#!/bin/sh
# Runs a command where the Rust toolchain is: here when `cargo` is installed,
# in the factory's container when it is not.
#
#   run.sh cargo test -p pli-local
#
# In the container the command works on a copy of the files git knows: the
# tracked ones, and new ones that are not ignored. So it cannot change the
# working folder. What cargo builds and downloads is kept between runs in two
# Docker volumes, pli-cargo-target and pli-cargo-registry.
#
# PLI_IMAGE names another image to use.
set -eu

if [ "$#" -eq 0 ]; then
  echo "usage: run.sh <command> [arguments]" >&2
  exit 2
fi

here=$(cd "$(dirname "$0")" && pwd)
root=$(git -C "$here" rev-parse --show-toplevel)

if command -v cargo >/dev/null 2>&1; then
  cd "$root"
  exec "$@"
fi

if ! command -v docker >/dev/null 2>&1; then
  echo "run.sh: neither cargo nor docker is installed" >&2
  exit 2
fi

if ! docker info >/dev/null 2>&1; then
  echo "run.sh: cargo is not installed and Docker is not running. Start Docker and try again." >&2
  exit 2
fi

image=${PLI_IMAGE:-}
if [ -z "$image" ]; then
  # The mini factory names the image after the folder of the main checkout
  # and tags it with the release that .sandcastle/factory.json names.
  common=$(git -C "$root" rev-parse --path-format=absolute --git-common-dir)
  folder=$(basename "$(dirname "$common")" | tr '[:upper:]' '[:lower:]')
  version=$(sed -n 's/.*"factoryVersion"[^"]*"\([^"]*\)".*/\1/p' "$root/.sandcastle/factory.json")
  image="mini-factory-$folder:${version:-latest}"
fi
if ! docker image inspect "$image" >/dev/null 2>&1; then
  echo "run.sh: the image $image is not built." >&2
  echo "Build it with the mini factory (factory build-image --repo <this repository>), or set PLI_IMAGE." >&2
  exit 2
fi

target=pli-cargo-target
registry=pli-cargo-registry
fresh=0
for volume in "$target" "$registry"; do
  if ! docker volume inspect "$volume" >/dev/null 2>&1; then
    docker volume create "$volume" >/dev/null
    fresh=1
  fi
done
if [ "$fresh" = 1 ]; then
  # A new volume belongs to root. Give both to the user the container runs as.
  docker run --rm -u 0 --entrypoint sh \
    -v "$target":/cache/target -v "$registry":/cache/registry "$image" \
    -c 'chown "$(stat -c %u:%g /home/agent)" /cache/target /cache/registry'
fi

echo "run.sh: no cargo here, running in the container image $image" >&2
cd "$root"
git ls-files -co --exclude-standard -z \
  | COPYFILE_DISABLE=1 tar --no-xattrs --null -cf - -T - 2>/dev/null \
  | docker run --rm -i --entrypoint sh \
      -v "$target":/cache/target \
      -v "$registry":/home/agent/.cargo/registry \
      -e CARGO_TARGET_DIR=/cache/target \
      "$image" \
      -c 'mkdir -p /tmp/work && tar -xf - -C /tmp/work && cd /tmp/work && exec "$@"' sh "$@"
