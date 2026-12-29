#!/bin/sh
# Prints the state of CI for the newest commit of a pull request or a branch:
# which jobs passed, which really failed, and which GitHub cancelled.
#
#   ci-state.sh 86          pull request 86
#   ci-state.sh main        the branch main
#   ci-state.sh             the branch that is checked out
#   ci-state.sh --log 86    also the end of the log of every job that failed
#   ci-state.sh --id 86     only the number of the CI run
#   ci-state.sh --run 123   the run with that number, also an older one, of
#                            any workflow
#   ci-state.sh --workflow compare.yml 100
#                            the run of another workflow than CI, by the
#                            name of its file
#
# The project has two workflows. CI (ci.yml) runs on every pull request and
# is what the state is about. Compare (compare.yml) runs on few pull requests
# and when started by hand; when the commit has a run of it, one more line
# names that run and how it ended.
#
# Exit code: 0 every job passed, 1 a job really failed, 3 no job failed but
# some were cancelled, 4 not finished or not started yet, 2 it could not ask.
# It changes nothing.
set -eu

log=0
only_id=0
target=""
run=""
workflow="ci.yml"
while [ "$#" -gt 0 ]; do
  case "$1" in
    --log) log=1 ;;
    --id) only_id=1 ;;
    --run)
      run=${2:-}
      [ -n "$run" ] || { echo "ci-state.sh: --run needs the number of a run" >&2; exit 2; }
      shift
      ;;
    --workflow)
      workflow=${2:-}
      [ -n "$workflow" ] || { echo "ci-state.sh: --workflow needs the file name of a workflow, such as compare.yml" >&2; exit 2; }
      shift
      ;;
    -*)
      echo "usage: ci-state.sh [--log] [--id] [--workflow <file>] [<pull request number> | <branch> | --run <run number>]" >&2
      exit 2
      ;;
    *) target=$1 ;;
  esac
  shift
done

here=$(cd "$(dirname "$0")" && pwd)
cd "$(git -C "$here" rev-parse --show-toplevel)"

if [ -n "$run" ]; then
  commit=$(gh run view "$run" --json headSha --jq .headSha) || exit 2
  branch=$(gh run view "$run" --json headBranch --jq .headBranch)
  started=$(gh run view "$run" --json createdAt --jq .createdAt)
  name=$(gh run view "$run" --json workflowName --jq .workflowName)
  what="a given run of the workflow $name, of the branch $branch, started $started"
  # Is this still the newest commit of its branch? An old failure may be
  # fixed by now, and a merged branch may be gone.
  newest=$(gh api "repos/{owner}/{repo}/commits/$branch" --jq .sha 2>/dev/null) || newest=""
  if [ -z "$newest" ]; then
    note="Its branch is gone: merged or deleted. This run says nothing about the code of today."
  elif [ "$newest" != "$commit" ]; then
    note="This is not the newest commit of $branch; that is $(echo "$newest" | cut -c1-7). Look at the branch itself for its state of today."
  else
    note="This is the newest commit of $branch."
  fi
elif [ -z "$target" ]; then
  target=$(git branch --show-current)
fi
case "${run:+a given run}${target}" in
  "a given run"*) ;;
  *[!0-9]*)
    what="branch $target"
    branch=$target
    commit=$(gh api "repos/{owner}/{repo}/commits/$branch" --jq .sha) || exit 2
    ;;
  *)
    what="pull request $target"
    branch=$(gh pr view "$target" --json headRefName --jq .headRefName) || exit 2
    commit=$(gh pr view "$target" --json headRefOid --jq .headRefOid) || exit 2
    ;;
esac

if [ -z "$run" ]; then
  run=$(gh run list --workflow "$workflow" --branch "$branch" --limit 30 --json databaseId,headSha \
    --jq "[.[] | select(.headSha == \"$commit\")][0].databaseId // empty") || exit 2
fi
if [ "$only_id" = 1 ]; then
  [ -n "$run" ] || exit 4
  echo "$run"
  exit 0
fi

short=$(echo "$commit" | cut -c1-7)
label="CI"
[ "$workflow" = "ci.yml" ] || label="The workflow $workflow"
if [ -z "$run" ]; then
  echo "$label for $what, commit $short: no run yet."
  echo "State: not started"
  exit 4
fi

# One line for each job: a word for its state, a tab, its name, a tab, its id.
jobs=$(gh run view "$run" --json jobs --jq '.jobs[] | [
  (if .status != "completed" then (if .status == "in_progress" then "running" else "waiting" end)
   elif .conclusion == "success" or .conclusion == "skipped" or .conclusion == "neutral" then "passed"
   elif .conclusion == "cancelled" then "cancelled"
   else "failed" end),
  .name, (.databaseId | tostring)] | @tsv') || exit 2
attempt=$(gh run view "$run" --json attempt --jq .attempt)

echo "$label for $what, commit $short: run $run, try $attempt"
[ -z "${note:-}" ] || echo "$note"
printf '%s\n' "$jobs" | sort -t "$(printf '\t')" -k 2 | awk -F '\t' '{ printf "  %-10s %s\n", $1, $2 }'

# Runs of the other workflows for the same commit, the newest of each. They
# are named and not counted: the state below is about the run above only.
gh run list --commit "$commit" --limit 30 --json databaseId,workflowName,status,conclusion --jq "
  [.[] | select(.databaseId != $run)] | group_by(.workflowName) | map(.[0]) | .[] |
  \"Also for this commit, not counted in the state below: the workflow \(.workflowName), run \(.databaseId): \" +
  (if .status != \"completed\" then \"not finished\"
   elif .conclusion == \"success\" then \"passed\"
   elif .conclusion == \"cancelled\" then \"cancelled\"
   else \"failed or cancelled\" end) +
  \". Read it with --run \(.databaseId).\"" 2>/dev/null || true

names() {
  printf '%s\n' "$jobs" | awk -F '\t' -v state="$1" '$1 == state { printf "%s%s", separator, $2; separator = ", " }'
}
failed=$(names failed)
cancelled=$(names cancelled)
open=$(printf '%s\n' "$jobs" | awk -F '\t' '$1 == "running" || $1 == "waiting"' | wc -l | tr -d ' ')

if [ -n "$failed" ]; then
  echo "State: failed: $failed"
  if [ "$log" = 1 ]; then
    printf '%s\n' "$jobs" | awk -F '\t' '$1 == "failed" { print $2 "\t" $3 }' | while IFS="$(printf '\t')" read -r name id; do
      text=$(gh run view "$run" --job "$id" --log-failed 2>/dev/null | cut -f3- | sed 's/^[0-9T:.-]*Z //')
      echo
      echo "--- $name: the lines that name a failure"
      printf '%s\n' "$text" | grep -E 'FAILED|panicked|^error|^failures:|^Diff in|##\[error\]' | head -n 30
      echo
      echo "--- $name: the end of its log"
      printf '%s\n' "$text" | tail -n 40
    done
  fi
  exit 1
fi
if [ "$open" != 0 ]; then
  echo "State: not finished: $open job(s) still to end"
  exit 4
fi
if [ -n "$cancelled" ]; then
  echo "State: cancelled, none failed: $cancelled"
  exit 3
fi
echo "State: passed"
