---
name: run-tests
description: Run this project's Rust checks and tests - cargo fmt, clippy, unit, integration and end-to-end tests - all of them, one crate, or one test by name. Use it whenever Rust code or a test changed, when someone asks whether the tests pass, or before saying that a change works. It works on a machine with no Rust toolchain.
---

# Run the checks and the tests

Two scripts, in `.claude/skills/run-tests/scripts/`. The commands below are
written from the root of the repository; the scripts work from any folder
inside it.

| To run | Command |
| ------ | ------- |
| Everything the factory runs: the fast checks, then the end-to-end tests | `.claude/skills/run-tests/scripts/checks.sh` |
| Only the fast checks: format, lint, unit and integration tests | `.claude/skills/run-tests/scripts/checks.sh fast` |
| Only the end-to-end tests | `.claude/skills/run-tests/scripts/checks.sh e2e` |
| The tests of one crate | `R cargo test -p pli-local` |
| One file of end-to-end tests | `R cargo test -p pli-e2e --test store_crash` |
| Every test of a crate whose name holds a word | `R cargo test -p pli-local delete` |
| The same, with what the tests print | `R cargo test -p pli-local delete -- --nocapture` |
| Any other cargo command | `R cargo <command>` |
| Any of these on another checkout, such as a worktree of an older commit | `PLI_CHECKOUT=<folder> R cargo test -p pli-local`, `PLI_CHECKOUT=<folder> .claude/skills/run-tests/scripts/checks.sh` |

`R` stands for `.claude/skills/run-tests/scripts/run.sh`.

The crates, as `Cargo.toml` at the root lists them:

| Crate | What it is |
| ----- | ---------- |
| `pli-engine` | the parts under the store: intervals, buckets, the bucket file, the index, the log |
| `pli-local` | the store itself: open, put, get, delete, scan |
| `pli-cli` | the command-line program `pli` |
| `pli-bench` | the performance program |
| `pli-compare` | the comparison program: one workload against several stores |
| `pli-e2e` | the end-to-end tests of all of them |

## Finding the tests for a topic

- The end-to-end tests are in `e2e/tests/`, one file for each thing the
  store does, named after it: `store_lock.rs` for the lock on the folder,
  `store_crash.rs` for a crash. List the folder, pick the file, and run it
  with `--test` and the file's name without `.rs`.
- Every crate may have such files in its own `tests/` folder, and `--test`
  works for them the same way: `R cargo test -p pli-local --test store_scan`.
- For a question about a topic, run both: the crate's tests with the word,
  and the end-to-end file of that topic if there is one.
- The word after the crate is matched against the full name of each test,
  which is its module and its function: `log` finds every test in the module
  `log` and every test with "log" in its name. It is not matched against
  file names. The match is on a part of the name and minds capitals, so use
  the short form of a word: `scan`, not `scans`.
- A word that matches nothing is not a failure: cargo prints `0 passed` for
  every file and ends without an error. That is not a pass. Check that the
  number of tests that ran is not zero, and if it is, look for the right
  name with `R cargo test -p <crate> -- --list`.
- Cargo prints one `test result` line for each test program of the crate, so
  a run with a word prints many lines with `0 passed` and the rest
  `filtered out`. The count to report is the sum of the lines.

## How it works

- `checks.sh` reads its commands from `.sandcastle/factory.json`, the same
  list the factory and CI use. Do not copy the commands anywhere else.
- It prints `==>` and the command before each one. The format and the lint
  commands print nothing more when they pass. It stops at the first command
  that fails and prints `FAILED:` with that command. When all passed, its
  last two lines are `All 4 commands passed.` and the sum of the tests,
  `Tests: 496 passed, 0 failed, 1 ignored.` with the numbers of the day.
- One test is ignored on purpose: `write_the_kept_stores` writes into the
  repository and is run by name only. "1 ignored" is not a problem.
- `run.sh` uses `cargo` when it is installed. When it is not, it runs the
  command in the factory's container, on a copy of the files git knows:
  tracked files, and new files that are not ignored.
- Because the container works on a copy, a command cannot change the working
  folder. `cargo fmt` changes nothing there: run
  `R cargo fmt --all -- --check` and apply the difference it prints.
- In the container, `run.sh` first prints two lines: one names the image,
  one the commit and the folder of the code it runs, and says when that
  folder has changes that are not committed. Paths that begin with
  `/cache/target` are inside the container.
- The first run builds everything and takes a minute or two. Later runs
  reuse the build.
- In the container every checkout of the repository shares one build, and a
  run still builds the code of its own checkout. `run.sh` compares each file
  with the same file of the run before, in whichever checkout that run was,
  and cargo builds again the crates whose files differ. When a file was
  changed or checked out does not matter. So a second worktree costs only
  the crates that differ, and the crates from outside, RocksDB among them,
  are built once for all checkouts.
- One run uses that build at a time. A second run, from this checkout or
  another, prints `another run is using the build. Waiting for it to end.`
  and starts when the first has ended. That is not a failure.
- `PLI_CHECKOUT=<folder>` runs these scripts on the code of the checkout in
  that folder, and `checks.sh` then reads that checkout's list of commands.
  Use it for a worktree of an older commit, not the scripts inside that
  worktree: until January 2027 `run.sh` could reuse the build of another
  checkout, and a commit from before then still has that script.

## What to report

- Passed: say which command ran and the number of tests that passed.
- Failed: give the name of each failing test and the lines of its failure,
  as printed. Do not summarise a failure away.
- A test that is slow is not a failed test. The end-to-end tests take about
  a minute.

## When a script cannot run

- "neither cargo nor docker is installed": say so and stop. Do not install a
  toolchain.
- "Docker is not running": say so and stop; the user starts it.
- "the image ... is not built": the factory's container image is missing.
  It is built with the mini factory, `factory build-image --repo <this
  repository>`. Ask before building it.
- Another image can be named with the variable `PLI_IMAGE`.
- "another run is using the build" and it does not end: `docker ps` shows
  the container of the run that holds the build. It belongs to another
  session or to a run whose terminal was closed. Say so and ask before
  stopping it.
