#!/bin/sh
# Builds the performance program pli-bench in release mode and runs it once
# for each load pattern: sequential, random, drifting. It prints the three
# tables, then one summary line for each pattern.
#
#   bench.sh                          the sizes CI uses, which are the
#                                     program's own defaults
#   bench.sh --keys 200000            any option of pli-bench, for all three
#   bench.sh --pattern random --deletes 50000
#                                     with --pattern, only that pattern
#
# It uses run.sh of the skill run-tests, so it works with cargo or in the
# factory's container.
set -eu

here=$(cd "$(dirname "$0")" && pwd)
run="$here/../../run-tests/scripts/run.sh"
if [ ! -x "$run" ]; then
  echo "bench.sh: the skill run-tests is missing: $run" >&2
  exit 2
fi

patterns="sequential random drifting"
for argument in "$@"; do
  case "$argument" in
    --pattern | --pattern=*) patterns="" ;;
    --help) exec "$run" cargo run --quiet --release -p pli-bench -- --help ;;
  esac
done

kept=$(mktemp -d)
trap 'rm -rf "$kept"' EXIT

# One shell in one place builds once and runs every pattern, so the runs
# share a machine and a build.
script='
patterns=$1
shift
cargo build --quiet --release -p pli-bench || exit 1
program=${CARGO_TARGET_DIR:-target}/release/pli-bench
if [ -z "$patterns" ]; then
  echo "=== pli-bench $*"
  "$program" "$@" || exit 1
  exit 0
fi
for pattern in $patterns; do
  echo "=== pli-bench --pattern $pattern $*"
  "$program" --pattern "$pattern" "$@" || exit 1
  echo
done
'

# "|| status=$?" keeps "set -e" from ending this group before the code of a
# failed run is written down.
{
  status=0
  "$run" sh -c "$script" sh "$patterns" "$@" || status=$?
  echo "$status" > "$kept/code"
} | tee "$kept/output"
code=$(cat "$kept/code")
if [ "$code" != 0 ]; then
  echo "bench.sh: FAILED with exit code $code" >&2
  exit "$code"
fi

echo "=== summary: exact counts first, then timings of this one run"
awk '
function show() {
  if (!seen) return
  printf "%-10s  files %s  per lookup %s  per scan %s", pattern, files, lookup, scan
  if (searches > 0) printf "  per nearest %s", nearest
  printf "  |  puts/s %s  lookups/s %s  scan %s us", puts, lookups, average
  if (searches > 0) printf "  nearest %s us", nearest_average
  printf "\n"
}
/^===/ { show(); seen = 0; searches = 0 }
$1 == "setting" && $2 == "pattern" { pattern = $NF; seen = 1 }
/bucket files/ { files = $NF }
/files per lookup/ { lookup = $NF }
/files per scan/ { scan = $NF }
/puts per second/ { puts = $NF }
/lookups per second/ { lookups = $NF }
/average scan/ { average = $NF }
/nearest searches/ { searches = $NF }
/files per nearest/ { nearest = $NF }
/average nearest/ { nearest_average = $NF }
END { show() }
' "$kept/output"
