---
name: run-bench
description: Run this project's performance program pli-bench and read its table - puts, lookups, scans and nearest searches, bucket files, files read per lookup, with keys of any of the four types. Use it when someone asks how fast the store is, whether a change made it faster or slower, or for the numbers of a milestone page. It works on a machine with no Rust toolchain.
---

# Run the performance program

One script, `.claude/skills/run-bench/scripts/bench.sh`, called `B` below;
the path is from the root of the repository. It builds `pli-bench` in release mode, runs it once for each of the three
load patterns, prints the three tables and ends with one summary line for
each pattern. It needs the skill `run-tests`, whose `run.sh` it uses. A run
at the usual sizes takes some seconds, and a minute or two more the first
time, for the build. It leaves no file in the repository. One run uses
one key type. The summary line names the nearest search only when searches
ran, so not with text keys.

| To run | Command |
| ------ | ------- |
| The three patterns at the sizes CI uses | `B` |
| The three patterns at the size of the milestone pages | `B --keys 200000` |
| One pattern only | `B --pattern random` |
| With deletes, writer threads or reader threads | `B --keys 200000 --deletes 50000`, `B --writers 4`, `B --readers 4` |
| With keys of another type: `u64` (the default), `i64`, `float` or `text` | `B --keys 200000 --key-type text` |
| With more nearest searches, or another number of keys for each | `B --nearest 1000 --nearest-k 50` |
| With every put forced to disk; use few keys, it is slow | `B --pattern sequential --keys 5000 --sync-writes` |
| Every option of the program | `B --help` |

Every option after `B` goes to `pli-bench` unchanged. The sizes CI uses are
the program's own defaults: 100,000 keys, buckets of 1,000 entries, 1,000
lookups, 100 scans of 100 keys, 100 nearest searches for 10 keys each,
`u64` keys, seed 1. The store keeps 16 buckets open;
that is the store's own setting, and the program has no option for it.

The three load patterns: `sequential` puts keys in rising order, `random`
in no order, `drifting` in an order that moves slowly upward, as a
time-ordered key does.

## Another commit

A run builds and times the code of the checkout it is started in. To time
another commit, for "did this change make it faster":

1. Make a worktree of the commit: `git worktree add --detach <folder> <commit>`.
2. Run this checkout's script on it: `PLI_CHECKOUT=<folder> B --keys 200000`.
   Do not run the `bench.sh` inside the worktree. An older commit has older
   scripts, and until January 2027 `run.sh` could time the build of another
   checkout: two commits then printed the same speeds.
3. Run `B` with the same options here, one run after the other, and set the
   two summaries side by side. "Here" is the commit this checkout is at,
   with its changes that are not committed; if that is not the other side
   of the comparison, make a second worktree for it. In the container,
   `run.sh` prints the commit and the folder of each run.
4. Remove the worktree: `git worktree remove <folder>`.

The build is shared between the checkouts, so each of these runs builds
only the crates that differ, in a few seconds. An option that the older
commit's `pli-bench` does not know fails there with the program's own
message.

## Reading the table

The first column of each row says what kind of number it is.

| Kind | Meaning | May it be compared between runs? |
| ---- | ------- | -------------------------------- |
| `setting` | what the run was asked to do | |
| `count` | counted, not timed: keys put, bucket files, bytes on disk, files read per lookup, per scan and per nearest search, writes to the log | Yes, exactly. With the same options it is the same number on every machine and every run. A count that moved means the behaviour changed. |
| `by timing` | a count that depends on how the threads took turns; shown with `--writers` above 1 | Roughly. It changes from run to run. |
| `timing` | puts, deletes and lookups per second, average scan and average nearest search in microseconds | Only roughly. A single run on a shared machine can be off by a tenth or more, and a container on a Mac is slower than Linux. |

So a claim like "this change made lookups 5% faster" cannot rest on one run
of the timings. A claim like "a lookup now reads 4 files, not 16" can.

A timing that differs by a factor of two or more between two runs with the
same options, or between two commits, is a finding all the same, even with
equal counts. Run it a second time, both sides when two commits
are compared; if it repeats, report it first, with its likely cause, and
say whether the cause is checked or guessed.

Rows that need a word:

- `log written to` is the number of writes to the log file. With one writer
  it equals the puts and deletes. `log forced to disk` is 0 unless
  `--sync-writes` is given. `log bytes at close` is the small header that is
  left when closing the store has emptied the log.
- `deletes per second` is 0 when no deletes were asked for. It was not
  measured.
- `lookups found` and `lookups not found` add up to the lookups. `scan
  entries` is all the entries the scans returned. `entries recovered` is
  what the store put back from its log when it was opened again: 0 after a
  clean close, which is what the program does.
- `nearest searches` and `nearest k` are settings: how many searches ran,
  and how many keys each asked for. `nearest keys found` is all the keys the
  searches returned: searches times k, unless the store holds fewer than k
  keys. `files per nearest` is the bucket files one search read, on
  average; set it next to `files per scan`. `average nearest (us)` is the
  time of one search.
- A nearest search needs number keys. With `--key-type text` none runs:
  `nearest searches` is 0, whatever `nearest k` says, and `nearest keys
  found`, `files per nearest` and `average nearest (us)` are 0. They were
  not measured. `--nearest` above 0 with `--key-type text` is refused.
- The three number types, `u64`, `i64` and `float`, share every `count`.
  `text` differs from them in four: `bytes on disk` is larger, since its
  keys are longer; `log bytes at close` may differ in a run with
  `--readers`; and the two nearest counts are 0. Any other count that
  differs between two key types is a finding.
- Two differences of speed are known, and are no new finding while they
  stay about as large. Lookups and scans on `text` keys take about 3.5
  times as long as on number keys. A nearest search takes 2.5 to 5 times as
  long as a scan, though it reads about as many files. Both were measured
  in January 2027 and wait for the tuning milestone.

## Setting it next to earlier numbers

- The milestone pages hold the earlier numbers: `docs/milestone-1.md`,
  section "First numbers", and, in a later milestone page that is done, its
  own section of numbers. Look for one; a page of a milestone that is only
  planned has none. They were run with 200,000 keys, so use
  `B --keys 200000`.
- Compare counts first. If the counts are equal, say so in one line and give
  the timings as a rough guide. If a count moved, that is the finding.
- The pages round: two places after the point, milliseconds for a scan,
  "7.9 million" for a rate. The table gives three places, microseconds and
  whole numbers. Round the table's number the same way before calling a
  count changed: 1.004 on a page that says 1.00 is equal.
- A row the earlier page does not have, such as the bytes on disk or the
  log rows, has nothing to be compared with. Give it as a new number.
- The numbers of the key types and of the nearest search are in
  `docs/milestone-4.md`, section "Numbers so far".
- Say where the run was made: in the factory's container on a Mac, or with
  `cargo` on which system. `run.sh` prints a line when it uses the
  container.
- CI runs the same program on every push, in the job `perf`. Its tables are
  on the summary page of the run and in the file `perf-table.txt` of the
  artifact `perf-table`: `gh run download <run id> -n perf-table`.

## When the script fails

It stops at the first pattern that fails, prints `bench.sh: FAILED` with
the exit code as its last line, and ends with that code. The program's own
message, and after a wrong option its whole help text, are further up. A
wrong option is the usual cause; `B --help` lists them. Without
`cargo`, Docker must be running; `run.sh` says so when it is not.
