# Shared by the scripts of this skill; it is read with ".", not run.
#
# Sets: repo     the main checkout of this repository, where the factory works
#       factory  the factory's program
#       ci       the folder of the scripts of the skill read-ci
#       here     the full path of the folder of these scripts
# and gives the functions factory_is_running and finish.

here=$(cd "$(dirname "$0")" && pwd)
common=$(git -C "$here" rev-parse --path-format=absolute --git-common-dir)
repo=$(dirname "$common")
ci="$here/../../read-ci/scripts"

# The mini factory is its own repository. It is looked for in the folder
# next to this one, or where the variable MINI_FACTORY points.
factory_home=${MINI_FACTORY:-$(dirname "$repo")/mini-factory}
factory="$factory_home/bin/factory"
if [ ! -x "$factory" ]; then
  echo "The mini factory is not at $factory_home." >&2
  echo "Set the variable MINI_FACTORY to its folder." >&2
  exit 2
fi
if [ ! -x "$ci/ci-state.sh" ]; then
  echo "The skill read-ci is missing: $ci" >&2
  exit 2
fi

# A project that names no release would run on whatever the factory's folder
# holds today. This project never does that.
release=$(sed -n 's/.*"factoryVersion"[^"]*"\([^"]*\)".*/\1/p' "$repo/.sandcastle/factory.json")
if [ -z "$release" ]; then
  echo "RESULT: not started: .sandcastle/factory.json names no factory release" >&2
  exit 2
fi

# Is the factory working on this repository now? It is started as
# "... run --repo <folder> --issue <n>" or "... watch --repo <folder> --pr <n>".
factory_is_running() {
  pgrep -f -- "(run|watch) --repo $repo --(issue|pr|parallel)" >/dev/null 2>&1
}

# After the factory is done with a pull request: say how it ended, in one
# line that begins with RESULT:, and end with the matching exit code.
#   0 merged   3 a draft   1 a real failure   4 still cancelled   5 left open
finish() {
  pr=$1
  state=$(gh pr view "$pr" --json state --jq .state)
  draft=$(gh pr view "$pr" --json isDraft --jq .isDraft)
  if [ "$state" = MERGED ]; then
    git -C "$repo" pull -q --ff-only origin "$(git -C "$repo" branch --show-current)" || true
    echo "RESULT: pull request $pr is merged"
    exit 0
  fi
  if [ "$state" != OPEN ]; then
    echo "RESULT: pull request $pr was closed without a merge"
    exit 5
  fi
  if [ "$draft" = true ]; then
    echo "RESULT: pull request $pr is a draft: the reviewer left findings open. Sort them with the skill sort-findings."
    exit 3
  fi
  code=0
  "$ci/ci-state.sh" "$pr" >/dev/null 2>&1 || code=$?
  case "$code" in
    1)
      "$ci/ci-state.sh" --log "$pr" || true
      echo "RESULT: pull request $pr is open: a CI job really failed and the factory did not fix it"
      exit 1
      ;;
    0)
      echo "RESULT: pull request $pr is open: CI passed, and the factory did not merge it. Its reason is in the lines above."
      exit 5
      ;;
  esac
  return 0
}
