#!/bin/sh
# Says whether a factory run can start: the project names a factory release,
# the factory's own check finds nothing to fix, the main checkout is on the
# base branch with nothing changed, and no run is going. It changes nothing.
set -eu
. "$(dirname "$0")/common.sh"

base=$(sed -n 's/.*"baseBranch"[^"]*"\([^"]*\)".*/\1/p' "$repo/.sandcastle/factory.json")
problems=0
echo "The project runs on factory release $release."
if [ "$(git -C "$repo" branch --show-current)" != "$base" ] || [ -n "$(git -C "$repo" status --porcelain)" ]; then
  echo "NOT READY: the checkout at $repo must be on $base with nothing changed."
  problems=1
fi
if pgrep -f "bin/factory (run|watch)" >/dev/null 2>&1; then
  echo "NOT READY: the factory is already running. One issue at a time."
  problems=1
fi
"$factory" doctor --repo "$repo" 2>&1 | grep -v 'tail -f\|log:' || problems=1
if [ "$problems" = 0 ]; then
  echo "READY"
else
  echo "NOT READY"
  exit 1
fi
