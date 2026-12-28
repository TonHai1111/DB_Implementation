#!/bin/sh
# Waits for CI on the newest commit of a pull request or a branch, and starts
# the jobs again that GitHub cancelled. It never starts a job again that
# really failed.
#
#   rerun-cancelled.sh 86        pull request 86, at most 4 tries
#   rerun-cancelled.sh main 2    the branch main, at most 2 tries
#
# It ends with the output of ci-state.sh and with its exit code: 0 every job
# passed, 1 a job really failed, 3 still cancelled after the last try,
# 4 CI did not start. It can take long: a cancelled job waited 15 minutes
# before GitHub gave it up.
set -eu

if [ "$#" -lt 1 ]; then
  echo "usage: rerun-cancelled.sh <pull request number | branch> [<tries>]" >&2
  exit 2
fi
target=$1
tries=${2:-4}

here=$(cd "$(dirname "$0")" && pwd)
state="$here/ci-state.sh"

# CI needs a moment to start after a push.
run=""
waited=0
while [ -z "$run" ] && [ "$waited" -lt 20 ]; do
  run=$("$state" --id "$target") || run=""
  if [ -z "$run" ]; then
    sleep 15
    waited=$((waited + 1))
  fi
done
if [ -z "$run" ]; then
  "$state" "$target" || true
  exit 4
fi

try=1
while :; do
  gh run watch "$run" --interval 30 >/dev/null 2>&1 || true
  code=0
  "$state" --log "$target" || code=$?
  case "$code" in
    3)
      if [ "$try" -ge "$tries" ]; then
        echo "rerun-cancelled.sh: still cancelled after $try tries. Not trying again."
        exit 3
      fi
      echo "rerun-cancelled.sh: starting the cancelled jobs again, try $((try + 1)) of $tries"
      gh run rerun "$run" --failed
      try=$((try + 1))
      sleep 20
      ;;
    4)
      # The watch ended early; look again.
      sleep 30
      ;;
    *)
      exit "$code"
      ;;
  esac
done
