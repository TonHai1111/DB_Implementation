#!/bin/sh
# Runs the project's commands, as the factory does. The commands are read
# from .sandcastle/factory.json, so this script never repeats them.
#
#   checks.sh         the fast checks, then the end-to-end tests
#   checks.sh fast    only the fast checks
#   checks.sh e2e     only the end-to-end tests
#
# It stops at the first command that fails and names it. When every command
# passed, it prints the number of commands and the sum of the tests.
set -eu

which=${1:-all}
case "$which" in
  all | fast | e2e) ;;
  *)
    echo "usage: checks.sh [all|fast|e2e]" >&2
    exit 2
    ;;
esac

here=$(cd "$(dirname "$0")" && pwd)
# PLI_CHECKOUT names another checkout to check, as in run.sh. Its own list of
# commands is the one that runs.
root=$(git -C "${PLI_CHECKOUT:-$here}" rev-parse --show-toplevel)

script=$(python3 - "$root/.sandcastle/factory.json" "$which" <<'PYTHON'
import json
import shlex
import sys

settings = json.load(open(sys.argv[1]))
lists = {"all": ["checks", "e2e"], "fast": ["checks"], "e2e": ["e2e"]}[sys.argv[2]]
commands = [command for name in lists for command in settings.get(name, [])]
if not commands:
    sys.exit("checks.sh: .sandcastle/factory.json names no command for " + sys.argv[2])
# Each command's output is also kept in a file, to add up the tests at the
# end. The command's own exit code is kept too: a pipe would hide it.
print('kept=$(mktemp -d)')
for command in commands:
    print("echo " + shlex.quote("==> " + command))
    print('{ { ' + command + '; } 2>&1; echo $? > "$kept/code"; } | tee -a "$kept/output"')
    print('[ "$(cat "$kept/code")" = 0 ] || { echo ' + shlex.quote("FAILED: " + command) + "; exit 1; }")
print("echo " + shlex.quote("All %d commands passed." % len(commands)))
print('''awk '/^test result:/ { passed += $4; failed += $6; ignored += $8 } END { printf "Tests: %d passed, %d failed, %d ignored.\\n", passed, failed, ignored }' "$kept/output"''')
PYTHON
)

exec "$here/run.sh" sh -c "$script"
