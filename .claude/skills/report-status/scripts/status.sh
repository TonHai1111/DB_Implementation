#!/bin/sh
# Gathers the facts for a status report from GitHub and from this machine:
# the milestones with open issues, the open pull requests with their state
# of CI, CI on main, and what is running now. It changes nothing.
#
#   status.sh
set -eu

here=$(cd "$(dirname "$0")" && pwd)
cd "$(git -C "$here" rev-parse --show-toplevel)"
ci="$here/../../read-ci/scripts/ci-state.sh"
label=$(sed -n 's/.*"issueLabel"[^"]*"\([^"]*\)".*/\1/p' .sandcastle/factory.json)

# The last line of ci-state.sh, without its first word.
ci_state() {
  if [ -x "$ci" ]; then
    "$ci" "$1" 2>/dev/null | sed -n 's/^State: //p' | tail -n 1
  else
    echo "not read: the skill read-ci is missing"
  fi
}

echo "== Milestones with open issues, in the order of their numbers"
gh api "repos/{owner}/{repo}/milestones?state=open&sort=due_on&per_page=100" \
  --jq 'sort_by(.number)[] | select(.open_issues > 0) | "\(.number)\t\(.title)\t\(.closed_issues)\t\(.open_issues)"' \
  | while IFS="$(printf '\t')" read -r number title closed open; do
    echo
    echo "$title: $closed closed, $open open"
    gh issue list --milestone "$title" --state open --limit 100 --json number,title,labels \
      --jq "sort_by(.number)[] | \"  #\(.number) \(.title)\(if ([.labels[].name] | index(\"$label\")) then \"  [for the factory]\" else \"  [not for the factory]\" end)\""
  done

echo
echo "== Milestones that are finished"
gh api "repos/{owner}/{repo}/milestones?state=all&per_page=100" \
  --jq 'sort_by(.number)[] | select(.open_issues == 0 and .closed_issues > 0) | "  \(.title): all \(.closed_issues) issues closed"'

echo
echo "== Open issues in no milestone"
gh issue list --state open --limit 100 --json number,title,milestone \
  --jq '[.[] | select(.milestone == null)] | if length == 0 then "  none" else (sort_by(.number)[] | "  #\(.number) \(.title)") end'

echo
echo "== Open pull requests"
pulls=$(gh pr list --state open --limit 50 --json number,title,isDraft,headRefName,files \
  --jq 'sort_by(.number)[] | [(.number | tostring), .title, (if .isDraft then "a draft" else "ready" end), .headRefName,
        (if ([.files[].path | select(startswith(".github/") or startswith(".sandcastle/"))] | length) > 0 then "touches .github/ or .sandcastle/: a person merges" else "-" end)] | @tsv')
if [ -z "$pulls" ]; then
  echo "  none"
else
  printf '%s\n' "$pulls" | while IFS="$(printf '\t')" read -r number title draft branch gates; do
    case "$branch" in
      factory/*) by="by the factory" ;;
      *) by="by Claude or a person" ;;
    esac
    echo "  #$number $title"
    echo "      $draft, $by, branch $branch"
    echo "      CI: $(ci_state "$number")"
    [ "$gates" = "-" ] || echo "      $gates"
  done
fi

echo
echo "== CI on main"
echo "  $(ci_state main)"

echo
echo "== Running now on this machine"
# The factory is started as "... run --repo <folder> --issue <n>" or
# "... watch --repo <folder> --pr <n>".
running=$(pgrep -fl -- "(run|watch) --repo [^ ]+ --(issue|pr) [0-9]+" 2>/dev/null \
  | sed -E -n 's/.* (run|watch) --repo [^ ]+ --(issue|pr) ([0-9]+).*/  the factory: \1 on \2 \3/p' | sort -u) || running=""
if [ -n "$running" ]; then
  printf '%s\n' "$running" | sed -e 's/ on pr / on pull request /'
else
  echo "  the factory is not running"
fi

echo
echo "== The last five merges"
gh pr list --state merged --limit 5 --json number,title,mergedAt \
  --jq '.[] | "  #\(.number) \(.title) (\(.mergedAt))"'
