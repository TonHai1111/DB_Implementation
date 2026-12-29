# Milestone 3: comparison, first part: the key-value store

Part of the [milestones](milestones.md). Drafted by Claude on 2026-12-27 at
Hai's request, and agreed by Hai the same day.

State: done on 2026-12-28. All nine issues are built and merged. They are
#64 to #72 on GitHub, grouped under the milestone "Milestone 3: comparison,
first part". The text of each issue is the specification; the table below is
the summary. The report is [`comparison-1.md`](comparison-1.md). How the run
went and what the comparison shows are at the end of this page.

## The goal

Hai asked on 2026-12-27 to know how the store does against other stores, to
see where to improve it. This first part is a first look, to get a feeling of
where the key-value store stands. The full comparison, with the columnar
database, is milestone 5.

At the end there is:

- **A comparison program** that runs the same workloads against this store
  and against other stores, on the same machine in the same run.
- **A check that the stores agree.** Before anything is timed, every store
  must give the same answers as a plain map in memory. Numbers from a store
  that answers wrongly are not reported.
- **A first report page** with the tables, and a first list of where this
  store is behind.

It is not tuned and it is not the last word: the report says what was run,
with which settings, and what was left out.

## Choices

Claude recommended these and Hai agreed to them on 2026-12-27.

| Question | Choice | Why |
| -------- | ------ | --- |
| Which stores | RocksDB and redb, next to this store and the plain map. | RocksDB is the LSM tree the papers compare with, and the usual reference. redb is a B-tree store written in Rust: a second, different design, and it builds in seconds, so the program can be finished and tested before the heavy RocksDB build is in place. |
| Where the code lives | A new crate, `compare/` (`pli-compare`), with the program `pli-compare`. Not in `bench/`, as the sketch said. | `pli-bench` runs on every pull request and on three systems. It should not carry other stores. The other stores are used by `pli-compare` only, never by the engine or the stores. |
| How RocksDB is kept out of the everyday build | It is behind a switch (a Cargo feature, `rocksdb`) that is off by default. redb is always built. | RocksDB is a large C++ program that is compiled from source, which takes minutes. With the switch off, the everyday checks and CI stay as fast as today. |
| RocksDB's settings | Its defaults, with compression off. The report prints every setting used. | Defaults are the least arguable choice. This store does not compress, so compression off compares like with like. |
| This store's settings | Bucket capacity and the number of open buckets are set for the size of the run, and printed. | With the default of 16 open buckets, the files a lookup reads grow with the size of the store. That is what the tuning of milestone 6 changes; until then a larger number of open buckets stands in for it. |
| How safe a write is | Every store keeps its log, and no store forces each write to disk. | For this store and RocksDB that is the same promise: a write survives the program ending, not a power cut. redb has no setting with that promise. With its commits not forced to disk, the puts since the last forced commit are lost if the program ends without a close, so its promise is weaker. The plan first said the promise was the same for every store; the review of issue 67 found that it is not. The settings line of `redb` and the report say so, and its load speed is read with this in mind. |
| One store at a time | The program starts itself again once for each store, in a fresh folder. | Memory and bytes written can then be measured for one store alone. |
| What is measured | Load speed; lookup time and scan time, as the median and the slowest 1 in 100; bytes on disk; bytes written for each byte stored; the most memory used. | The sketch's list. Bytes written and memory are read from Linux, so they are reported on Linux only. |
| Sizes | 1 million and 10 million keys, values of 100 bytes, in the three load patterns of milestone 1. Then 100,000 lookups, half of them for keys that are not there, and 1,000 scans of 100 keys and of 10,000 keys. | Large enough to leave memory and to make RocksDB merge. Small enough for one run on a GitHub machine in well under an hour. |
| When it runs | Started by hand, as its own CI workflow. On a pull request that changes `compare/`, a small run with RocksDB switched on checks that everything still builds and agrees. | Hai, 2026-12-27: not on every pull request. The small run keeps the RocksDB code from breaking unseen. |
| Which system | Linux only for the comparison. `pli-compare` without RocksDB still builds and passes its tests on macOS and Windows, as every crate does. | The numbers need one machine. RocksDB on three systems is build work that adds nothing to the first look. |

## What needs Hai

Two changes touch what checks the project, so the factory does not merge
them:

- **The container gets the Clang library.** Building RocksDB from Rust needs
  it, and the factory's container has a C++ compiler but no Clang (checked
  2026-12-27). This is one line in `.sandcastle/Dockerfile` and a rebuild of
  the image.
- **The new workflow file** in `.github/workflows/`.

Claude writes both as ordinary pull requests.

## The issues, in order

Each row is one GitHub issue. They run in this order, one at a time. The six
for the factory have the label `factory`; the three that Claude writes do
not, so the factory does not take them.

| # | GitHub | Issue | What it adds | End-to-end test | Who |
| - | ------ | ----- | ------------ | --------------- | --- |
| 1 | #64 | The container can build RocksDB | The Clang library in the factory's container, and the image rebuilt. | None: it changes no code. A build of the RocksDB crate in the container is shown in the pull request. | Claude writes, Hai merges |
| 2 | #65 | The comparison program, with this store and the plain map | The crate `pli-compare`: one small interface that every store is used through (open, put, get, scan, close), an adapter for this store and one for a plain map in memory, the workloads (the load patterns of `pli-bench`, lookups that hit and miss, scans), and a table with one row for each store. | A small run with both: the table has both rows, and their answers are equal. | Factory |
| 3 | #66 | The stores must agree | Before the timed run, every store runs a fixed workload of puts, overwrites, lookups and scans, and its answers are compared with the plain map's. A store that differs is named, and its numbers are left out. | A store that is made to answer wrongly on purpose is caught and left out; the others are reported. | Factory |
| 4 | #67 | redb | An adapter for redb, and a set of tests that every adapter must pass: put, overwrite, get, a missing key, scan in key order, reopen. | The small run with three stores; all agree. | Factory |
| 5 | #68 | RocksDB | An adapter for RocksDB behind the switch `rocksdb`, with fixed, printed settings. The same set of adapter tests, run with the switch on. | The small run with four stores, with the switch on; all agree. Run in the container, since everyday CI has the switch off. | Factory |
| 6 | #69 | One store at a time, and what it cost | The program starts itself again for each store, in a fresh folder, and reports bytes on disk, bytes written for each byte stored and the most memory used. Outside Linux the last two say "not measured". | The small run in this mode: one row for each store, with bytes on disk that match the folder. | Factory |
| 7 | #70 | Timings as a spread | Lookup and scan times as the median and the slowest 1 in 100, not only an average. | The small run: the counts behind each figure are exact, and the median is never above the slowest 1 in 100. | Factory |
| 8 | #71 | The comparison workflow | A workflow started by hand with the size as its input, which builds with RocksDB, runs every store and saves the tables. On a pull request that changes `compare/`, it does a small run instead. | None: it changes CI. The first run by hand is shown in the pull request. | Claude writes, Hai merges |
| 9 | #72 | The first report | A run at 1 million and at 10 million keys, and the page `docs/comparison-1.md`: the tables, the settings, what was left out, and where this store is behind. | None: it is a page. | Claude writes, Hai merges |

Rules that apply to every issue come from [`code-layout.md`](code-layout.md).
Issues 2 to 7 add dependencies to `pli-compare` only: redb, and RocksDB behind
its switch. No other crate gets a new dependency.

## What to expect from the numbers

- **Loading.** This store writes each key once and never merges, so it should
  load fast and write few bytes for each byte stored. That is the papers'
  claim, and the first thing to confirm.
- **Lookups on random keys.** This is where the store is weak today. A
  lookup reads every bucket file whose range holds the key, and each of them
  whole. In milestone 1 that was 16 files for a lookup at 200,000 keys, and
  it grows with the store. The report will show it plainly.
- **Nothing is cached.** RocksDB and redb keep recently read data in memory.
  This store reads the file again for every lookup.

A poor number here is a finding, not a fault of the comparison. The list of
them is what milestone 6 works from.

## Left for the second part (milestone 5)

- The columnar database, and a columnar database to compare it with.
- More stores: LevelDB, LMDB, sled.
- RocksDB with tuned settings, such as a filter that skips files without
  reading them.
- Writes that are forced to disk, deletes, and several threads.
- Lookups right after a restart, when nothing is in the system's file cache.

## How it is run

As in milestones 1 and 2: one issue at a time, the factory merges each one
once its checks, its review and CI have passed, and the run stops at the first
issue that fails or ends as a draft. A small finding of the reviewer goes back
to the factory without asking (Hai, 2026-12-27).

It starts after milestone 2 and the [skills step](skills-step.md). #64 can
be merged at any time before that; only #68 depends on it.

## How the run went

The nine issues were built on 2026-12-27 and 2026-12-28, in nine pull
requests: #74, #89, #94, #95, #96, #97, #99, #100, and the one with the
report.

- **Who built and who merged.** The mini factory built #65 to #70 and merged
  all six itself. Claude wrote #64, #71 and #72, which change the container,
  CI and a page, and Hai had them merged.
- **The order changed once.** #68, RocksDB, needs the Clang library in the
  container, which is #64 and waited for Hai's word. So the factory built
  #69 and #70 first, and #68 after them.
- **The plan was wrong in one place.** It said every store gives the same
  promise for a write. The review of #67 found that redb does not: with its
  commits not forced to disk, the puts since the last forced commit are lost
  if the program ends without a close. The row "How safe a write is" above
  was corrected in pull request #98, and the report says it too.
- **macOS machines.** On #67 GitHub cancelled the job `check-macos` eight
  times in a row because no machine was free. It passed on the ninth start,
  and the pull request merged almost two hours after it was opened.
- **The comparison workflow.** A run on `main` cannot use the RocksDB build
  that a pull request kept, so the first run on `main` built it again, in
  6 minutes. Later runs reuse it.
- **The runs for the report.** Two runs, one for each size, started by hand
  on 2026-12-28. Both passed, and all four stores agreed with the plain map
  in every table. The run at 10 million keys waited 19 minutes for a
  machine and then took 21 minutes. GitHub gave the two runs two different
  machines, so the stores of one size are compared on one machine, and the
  two sizes are not compared with each other for speed.

## What the comparison shows

In short; the tables, the settings and the limits are in
[`comparison-1.md`](comparison-1.md).

- **Lookups are far behind.** With 10 million random keys this store
  answers 158 lookups a second, against 344,068 for redb and 70,197 for
  RocksDB. On keys that arrive in order a lookup is still about 100 times
  slower.
- **Loading is the strong side.** It loads 3 to 8 times faster than redb,
  as fast as RocksDB on random keys, and at 0.69 to 0.86 of RocksDB's speed
  on keys that arrive in order.
- **Bytes written.** 2.32 for each byte stored, at every size and in every
  pattern. That is the most of the three stores at 1 million keys, and the
  least at 10 million random keys, where RocksDB writes 3.90 and redb
  16.50.
- **Range queries, which the papers are about, were hardly tested.** The
  papers measure queries that return 0.3% to 57% of the rows; the widest
  scan of the two runs returns 1% at most. The gap gets smaller as a scan
  gets wider. A side trial on another machine, with scans of 1%, 10% and
  30% of the keys, found this store about 3 times slower than RocksDB at
  every width. Hai asked on 2026-12-28 for wide range queries and searches
  for the nearest values in the next milestones; see
  [`milestones.md`](milestones.md).

## When it is done

- The nine issues, #64 to #72, are closed.
- `docs/comparison-1.md` is merged, with numbers from one run on one machine.
  As it went, there was one run for each size, and the two ran on two
  machines; see [How the run went](#how-the-run-went).
- [`milestones.md`](milestones.md) and the roadmap are updated.
