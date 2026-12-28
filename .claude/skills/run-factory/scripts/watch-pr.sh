#!/bin/sh
# Lets the factory watch one of its pull requests to the end: it waits for
# CI, has failures and comments handled, reviews the final commit and merges.
# Jobs that GitHub cancelled are started again, and the factory watches once
# more.
#
#   watch-pr.sh 59
#
# The last line begins with RESULT: and says how it ended. Exit code:
# 0 merged, 3 a draft, 1 a real failure, 4 still cancelled, 5 left open for
# another reason, 2 it could not start.
set -eu

if [ "$#" -ne 1 ]; then
  echo "usage: watch-pr.sh <pull request number>" >&2
  exit 2
fi
pr=$1
. "$(dirname "$0")/common.sh"

round=1
while :; do
  "$factory" watch --repo "$repo" --pr "$pr" 2>&1 | grep -v 'tail -f\|log:' || true
  finish "$pr"
  # Still open, not a draft, no job failed: jobs were cancelled or are not
  # finished. Start the cancelled ones again and let the factory look again.
  if [ "$round" -ge 3 ]; then
    echo "RESULT: pull request $pr is open: the factory watched it $round times and did not merge it"
    exit 5
  fi
  code=0
  "$ci/rerun-cancelled.sh" "$pr" || code=$?
  if [ "$code" = 3 ]; then
    echo "RESULT: pull request $pr is open: GitHub cancelled jobs again and again. Nothing failed. Run watch-pr.sh $pr later."
    exit 4
  fi
  round=$((round + 1))
done
