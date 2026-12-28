#!/bin/sh
# Takes one issue through the mini factory: implement, checks, review, pull
# request, CI, merge. One issue at a time; never start a second run while
# one is going.
#
#   run-issue.sh 65
#
# It runs for a long time, often half an hour: run it in the background.
# The last line begins with RESULT: and says how it ended. Exit code:
# 0 merged, 3 a draft, 1 a real failure, 4 still cancelled, 5 left open for
# another reason, 2 it could not start.
set -eu

if [ "$#" -ne 1 ]; then
  echo "usage: run-issue.sh <issue number>" >&2
  exit 2
fi
issue=$1
. "$(dirname "$0")/common.sh"

label=$(sed -n 's/.*"issueLabel"[^"]*"\([^"]*\)".*/\1/p' "$repo/.sandcastle/factory.json")
base=$(sed -n 's/.*"baseBranch"[^"]*"\([^"]*\)".*/\1/p' "$repo/.sandcastle/factory.json")
cd "$repo"

# What must hold before a run.
state=$(gh issue view "$issue" --json state --jq .state) || exit 2
if [ "$state" != OPEN ]; then
  echo "RESULT: not started: issue $issue is not open"
  exit 2
fi
if ! gh issue view "$issue" --json labels --jq '.labels[].name' | grep -qx "$label"; then
  echo "RESULT: not started: issue $issue has no label $label, so it is not for the factory"
  exit 2
fi
if [ "$(git branch --show-current)" != "$base" ] || [ -n "$(git status --porcelain)" ]; then
  echo "RESULT: not started: the checkout at $repo must be on $base with nothing changed"
  exit 2
fi
if factory_is_running; then
  echo "RESULT: not started: the factory is already running. One issue at a time."
  exit 2
fi
git pull -q --ff-only origin "$base"

kept=$(mktemp -d)
"$factory" run --repo "$repo" --issue "$issue" --watch 2>&1 | grep -v 'tail -f\|log:' | tee "$kept/output" || true
pr=$(sed -n 's#.*Opened pull request: .*/pull/\([0-9][0-9]*\).*#\1#p' "$kept/output" | head -n 1)
rm -rf "$kept"
if [ -z "$pr" ]; then
  echo "RESULT: issue $issue has no pull request: the run stopped before it. Its reason is in the lines above."
  exit 5
fi

finish "$pr"
# Open, not a draft, nothing failed: only cancelled or unfinished jobs are
# in the way. watch-pr.sh starts them again and lets the factory merge.
# "$here" is the full path of this folder. "$0" may be a path from the
# folder the script was started in, and this script has changed folder.
exec "$here/watch-pr.sh" "$pr"
