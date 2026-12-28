#!/bin/sh
# Checks the text of an issue against the rules of the skill write-issues,
# before the issue is created.
#
#   check-issue.sh body.md              a file with the text
#   check-issue.sh --issue 66           an issue that is already on GitHub
#
# It prints one line for each problem. A line that begins with "must" is a
# broken rule. A line that begins with "look" is something the script
# cannot judge: read the line it names and decide. Exit code: 0 no "must"
# line, 1 at least one, 2 it could not read the text.
set -eu

here=$(cd "$(dirname "$0")" && pwd)

if [ "$#" -eq 2 ] && [ "$1" = "--issue" ]; then
  text=$(cd "$here" && gh issue view "$2" --json body --jq .body) || exit 2
elif [ "$#" -eq 1 ] && [ -f "$1" ]; then
  text=$(cat "$1")
else
  echo "usage: check-issue.sh <file> | --issue <number>" >&2
  exit 2
fi

printf '%s\n' "$text" | awk '
BEGIN { must = 0 }
function rule(words) { print "must: " words; must = 1 }
function look(words) { print "look: " words }
/^## Done when/ { in_list = 1; has_list = 1; next }
/^## / { in_list = 0 }
# The list ends at the first line that is neither a line of it, nor a
# sub-line, nor empty: the notes under the list are not lines to tick.
in_list && !/^- / && !/^[ \t]/ && !/^$/ { in_list = 0 }
/</ && />/ && /<[A-Za-z][^>]*>/ && !/`[^`]*<[^`]*`/ { placeholder = 1 }
/issue [0-9]+ of [0-9]+/ { counted = 1 }
in_list && /^- / {
  items++
  line = $0
  if (line ~ /e2e\/tests\/[a-z0-9_]+\.rs/) e2e = 1
  if (line ~ /No end-to-end test/) no_e2e = 1
  if (line ~ /code-layout\.md/) layout = 1
  if (line ~ /^- Nothing under/) untouched = 1
  if (line ~ /[Uu]nit test/) unit = 1
  if (line ~ /CI/ && line ~ /(pass|green|succeed)/) rule("a \"Done when\" line waits for CI, which the reviewer cannot see before the pull request exists: " line)
  if (line ~ /(is|are|gets|was) merged/) rule("a \"Done when\" line waits for a merge: " line)
  if (line ~ /[Pp]ull request/ && line !~ /person merges/) rule("a \"Done when\" line is about the pull request, which does not exist when the reviewer reads the change: " line)
  if (line ~ /(longer|faster|slower|quicker|more time|less time) than before/) look("this line compares a time with before, and nothing says what before was: " line)
  if (line ~ /only required|is not required/) look("is this a line to tick, or a note for under the list? " line)
  if (line ~ /(works|is correct|is fast|as expected|properly)\.?$/) look("can a reviewer check this line? " line)
}
END {
  if (!has_list) rule("there is no \"## Done when\" list")
  else {
    if (items < 3) rule("the \"Done when\" list has fewer than three lines")
    if (!e2e && !no_e2e) rule("no line names an end-to-end test file under e2e/tests/, and none says \"No end-to-end test\" with the reason")
    if (!layout) rule("no line asks for docs/code-layout.md to be brought up to date")
    if (!untouched) rule("no line begins with \"Nothing under\" and names what must not be changed")
    if (!unit && !no_e2e) look("no line names unit tests")
  }
  if (placeholder) rule("a placeholder of the template is still in the text")
  if (counted) rule("the text counts the issue, as in \"issue N of M\"; issues are named by their GitHub number only")
  if (items > 14) look("the \"Done when\" list has " items " lines; is this two issues?")
  if (!must) print "No rule is broken. Read every \"look\" line all the same."
  exit must
}'
