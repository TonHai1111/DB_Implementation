#!/bin/sh
# Runs a command where the Rust toolchain is: here when `cargo` is installed,
# in the factory's container when it is not.
#
#   run.sh cargo test -p pli-local
#
# In the container the command works on a copy of the files git knows: the
# tracked ones, and new ones that are not ignored. So it cannot change the
# working folder. What cargo builds and downloads is kept between runs in two
# Docker volumes, pli-cargo-target-2 and pli-cargo-registry, which every
# checkout of this repository shares.
#
# A run builds the code of its own checkout, whatever was built before:
# the script sets the time of every file of the copy from the file's content
# (see below), and only one run uses the build at a time.
#
# PLI_IMAGE names another image to use.
# PLI_CHECKOUT names another checkout to run the command in: these scripts,
# that code. It is for a worktree of a commit that has older scripts.
set -eu

if [ "$#" -eq 0 ]; then
  echo "usage: run.sh <command> [arguments]" >&2
  exit 2
fi

here=$(cd "$(dirname "$0")" && pwd)
root=$(git -C "${PLI_CHECKOUT:-$here}" rev-parse --show-toplevel)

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

# The name ends in 2 because run.sh wrote builds into pli-cargo-target before
# it set the times of the files. A checkout with that older run.sh still
# does, and a build made that way must not be taken for one of these.
target=pli-cargo-target-2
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

# What runs in the container, before the command.
inside=$(cat <<'INSIDE'
set -eu

# One run at a time. Every checkout builds into the same folder, so a second
# run would build over the programs the first is still using.
exec 9>/cache/target/.pli-lock
if ! flock -n 9; then
  echo "run.sh: another run is using the build. Waiting for it to end." >&2
  flock 9
fi

mkdir -p /tmp/work
tar -xf - -C /tmp/work
cd /tmp/work

# Cargo builds a crate again when one of its files is newer than its last
# build. The times the files have in a checkout say when git wrote them
# there, not whether this build has seen what is in them: the files of a
# second worktree at another commit can all be older than the last build.
# So the times are set here. The volume keeps the files of the last run. A
# file with the same content as then gets the time it had then, and every
# other file gets the time now. Cargo then builds again exactly the crates
# whose files differ from the last run, in whichever checkout that was.
last=/cache/target/.pli-last-sources
find . -type f -exec sh -c '
  last=$1
  shift
  for file; do
    if cmp -s "$file" "$last/$file"; then
      touch -r "$last/$file" "$file"
    else
      touch "$file"
    fi
  done' sh "$last" {} +
rm -rf "$last"
cp -a . "$last"

exec "$@"
INSIDE
)

echo "run.sh: no cargo here, running in the container image $image" >&2
cd "$root"
changes=""
[ -z "$(git status --porcelain)" ] || changes=", with changes that are not committed"
echo "run.sh: the code is commit $(git rev-parse --short HEAD) in $root$changes" >&2
git ls-files -co --exclude-standard -z \
  | COPYFILE_DISABLE=1 tar --no-xattrs --null -cf - -T - 2>/dev/null \
  | docker run --rm -i --entrypoint sh \
      -v "$target":/cache/target \
      -v "$registry":/home/agent/.cargo/registry \
      -e CARGO_TARGET_DIR=/cache/target \
      "$image" \
      -c "$inside" sh "$@"
