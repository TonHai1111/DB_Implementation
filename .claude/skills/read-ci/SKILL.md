---
name: read-ci
description: Read the state of this project's CI on GitHub for a pull request or for main - which jobs passed, which really failed and why, and which GitHub cancelled because no machine was free - and start cancelled jobs again. Use it when someone asks whether CI passed, why a pull request is not merged, what a red cross on GitHub means, or before merging anything.
---

# Read CI

Two scripts in `.claude/skills/read-ci/scripts/`; the paths below are from
the root of the repository. They use the `gh` program, which must be signed
in.

| To do | Command |
| ----- | ------- |
| The state of CI for a pull request | `.claude/skills/read-ci/scripts/ci-state.sh 86` |
| For `main`, or any branch | `.claude/skills/read-ci/scripts/ci-state.sh main` |
| With the reason of every job that failed | `.claude/skills/read-ci/scripts/ci-state.sh --log 86` |
| An older run, by its number; `--log` may be left out | `.claude/skills/read-ci/scripts/ci-state.sh --log --run 52212441112` |
| Wait for CI, and start cancelled jobs again | `.claude/skills/read-ci/scripts/rerun-cancelled.sh 86` |
| The comparison workflow of a pull request or branch | `.claude/skills/read-ci/scripts/ci-state.sh --workflow compare.yml 86` |

`ci-state.sh` changes nothing. It looks at the CI run of the newest commit
of the pull request or branch, prints one line for each job, and ends with
a line that begins with `State:`.

- The word before each job is `passed`, `failed`, `cancelled`, `running`, or
  `waiting`, which means that no machine has taken the job yet.
- "try 2" in the first line means the jobs of this run were started a second
  time; each start of cancelled jobs adds one.
- GitHub gives up on a waiting job after 15 minutes. The output does not say
  how long a job has waited.
- With `--run`, the first lines also name the branch, the time the run
  started, and whether its commit is still the newest of that branch. An
  old run tells what was wrong with that commit. Before saying that
  something is wrong now, look at the branch or pull request itself.

## Two workflows

The project has two workflows on GitHub.

- `CI` (`ci.yml`) runs on every pull request and every push to `main`. The
  state that `ci-state.sh` prints is the state of this one, and
  `rerun-cancelled.sh` waits for this one only.
- `Compare` (`compare.yml`) builds the comparison program with RocksDB. It
  runs when a person starts it, and on a pull request that changes
  `compare/`, `Cargo.lock` or the workflow file. It has one job, `compare`,
  on Linux. Its first run after a change of `Cargo.lock` compiles RocksDB
  and takes several minutes longer than CI.

When the commit also has a run of the other workflow, `ci-state.sh` prints
one more line above the `State:` line: "Also for this commit, not counted
in the state below", with the workflow, the number of the run and how it
ended. Read that run with `--run <number>`, or with `--workflow
compare.yml` and the pull request. A pull request is ready only when that
run passed too. A run started by hand belongs to no pull request: find it
with `gh run list --workflow compare.yml` and read it with `--run`.

## The five states

The `State:` line begins with one of these.

| `State:` | Exit code | What it means | What to do |
| -------- | --------- | ------------- | ---------- |
| `passed` | 0 | Every job passed. | Say so. |
| `failed: <jobs>` | 1 | A job ran and failed. This is real. | Run with `--log`, read why, and report it. Do not start it again. |
| `cancelled, none failed: <jobs>` | 3 | No job failed. GitHub gave up on some before they ran. | Start them again with `rerun-cancelled.sh`, without asking. |
| `not finished: <n> job(s) still to end` | 4 | Jobs are still running or waiting for a machine. | Wait, or use `rerun-cancelled.sh`, which waits. |
| `not started` | 4 | There is no run for the newest commit yet. | Wait a minute; CI starts shortly after a push. |

## A cancelled job is not a failed job

CI has seven jobs: `check`, `e2e` and `perf` on Linux, `check-macos` and
`e2e-macos`, `check-windows` and `e2e-windows`. GitHub often has no macOS
machine free. A job that waits 15 minutes for one is cancelled, with the
note "The job was not acquired by Runner of type hosted even after multiple
attempts". Nothing ran, so nothing was tested and nothing is wrong with the
code.

- GitHub shows such a run with a red cross, and `gh` lists the whole run as
  `failure`. Do not trust that word. Look at the jobs, which `ci-state.sh`
  does.
- A cancelled job is started again without asking anyone:
  `rerun-cancelled.sh <pull request or branch>`. It waits for the run,
  starts the cancelled jobs again up to 4 times (a second number changes
  that), and ends with the state. It can take long, half an hour or more,
  so run it in the background.
- It never starts a job again that really failed. When a job failed, it
  prints the reason and ends with exit code 1.
- If jobs are still cancelled after the last try, say so and stop. Do not
  loop. The work is not lost: the jobs can be started again later.
- A job may also be cancelled because a newer commit was pushed. The scripts
  look only at the newest commit, so that case does not show up.
- If a commit is pushed while `rerun-cancelled.sh` waits, it stops with exit
  code 4 and says so. Run it again; it then waits for the new commit.

## Reading a real failure

`--log` prints, for every failed job, first the lines that name a failure
(`FAILED`, `panicked`, `error`), then the last 40 lines of the log.

- Report the job, the failing test or command, and the lines of the
  failure, as printed. The values of a failed comparison are in the second
  part, so read both.
- Say which system the job ran on. A failure in `check-windows` or
  `check-macos` alone, with `check` passing, is a difference between the
  systems, and it cannot be reproduced on Linux or in the factory's
  container.
- A failure in `check` or `e2e` can be reproduced with the skill
  `run-tests`.
- Do not fix a failure, start it again, or merge anything on your own
  because of what CI says. Report, and ask.

## What a pull request needs

`main` is protected: `check` and `e2e` must pass before GitHub allows a
merge. The other five jobs are not required by GitHub, but this project
merges only when all seven passed, and the job `compare` too on a pull
request that has it.
