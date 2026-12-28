#!/bin/sh
# Prints what the factory's reviewer left open on a pull request: the
# verdict of the newest review, the lines of "Done when" it did not tick,
# its open findings, and whether a finding was already sent back.
#
#   findings.sh 59
#   findings.sh --all 59    every review in order, not only the newest: use
#                           it to see whether a finding came back
#
# It changes nothing.
set -eu

all=0
if [ "${1:-}" = "--all" ]; then
  all=1
  shift
fi
if [ "$#" -ne 1 ]; then
  echo "usage: findings.sh [--all] <pull request number>" >&2
  exit 2
fi
pr=$1

here=$(cd "$(dirname "$0")" && pwd)
cd "$(git -C "$here" rev-parse --show-toplevel)"

merged=$(gh pr view "$pr" --json state --jq .state) || exit 2
state=$(gh pr view "$pr" --json state,isDraft,title \
  --jq '"\(.title): \(.state | ascii_downcase)\(if .isDraft then ", a draft" else "" end)"') || exit 2
echo "Pull request $pr, $state"

# The factory reviews before it opens the pull request, and writes that
# review into the description. It reviews the final commit again in watch,
# and writes that one as a comment. The newest of the two counts.
show() {
  awk '
  /^\*\*Verdict/ { print ""; print; verdict = 1 }
  /^- \[ \]/ { if (!unticked) { print ""; print "Lines of \"Done when\" that are not ticked:" } unticked = 1; print }
  /^Open findings:/ { print ""; print; open = 1; findings = 0; next }
  open && /^- / { print; findings++; next }
  open && !/^- / { open = 0 }
  END {
    if (!verdict) { print ""; print "No verdict was found. The factory may not have reviewed this pull request." }
    else if (!findings) { print ""; print "Open findings: none" }
  }'
}
final='[.comments[] | select(.body | startswith("mini-factory: review of the final change"))]'
count=$(gh pr view "$pr" --json comments --jq "$final | length")

if [ "$all" = 1 ]; then
  echo
  echo "=== Review 1: in the description, made before the pull request was opened"
  gh pr view "$pr" --json body --jq .body | show
  index=0
  while [ "$index" -lt "$count" ]; do
    echo
    echo "=== Review $((index + 2)): $(gh pr view "$pr" --json comments --jq "$final | .[$index].body | split(\"\n\")[0]")"
    gh pr view "$pr" --json comments --jq "$final | .[$index].body" | show
    index=$((index + 1))
  done
elif [ "$count" != 0 ]; then
  echo "The newest review: of the final change, in a comment."
  gh pr view "$pr" --json comments --jq "$final | last | .body" | show
else
  echo "The newest review: the one in the description, made before the pull request was opened."
  gh pr view "$pr" --json body --jq .body | show
fi

# Why the factory did not merge, in its own words, the last time it said so.
# For a merged pull request that is history, and it is left out.
[ "$merged" = MERGED ] || gh pr view "$pr" --json comments \
  --jq '[.comments[] | select(.body | startswith("mini-factory: this project lets the factory merge, but not"))] | last | .body // empty' \
  | awk 'NR == 1 { print ""; print "The last reason the factory gave for not merging:" } /^- / { print }'

# A comment without the factory'"'"'s mark was written by a person, or sent
# back for one. A finding goes back once only.
echo
gh pr view "$pr" --json comments \
  --jq '[.comments[] | select(.body | contains("<!-- mini-factory") | not)]
        | "Comments that are not the factory'"'"'s: \(length)",
          (.[] | "  \(.createdAt) \(.body | split("\n")[0] | .[0:100])")'
