# Milestones: the big picture

The [roadmap](roadmap.md) says what is being built and why: a key-value store
and a columnar database on the PLI ideas, each in a portable version and a
cloud version. This page breaks that into milestones, in the order they are
built. Each milestone ends with something a person can use and measure.

Written 2026-12-27. Milestone 1 is built; its page is
[`milestone-1.md`](milestone-1.md). Milestone 2 is built too; its page is
[`milestone-2.md`](milestone-2.md). Milestone 3 is built as well, on
2026-12-28; its page is [`milestone-3.md`](milestone-3.md) and its report is
[`comparison-1.md`](comparison-1.md). Milestone 4 is being built; its page is
[`milestone-4.md`](milestone-4.md), agreed by Hai on 2027-01-01, and the
first three stages, #106 to #112, #122 to #127 and #135 to #138, are built,
and of the fourth, the table, #144 to #149 are built and #158 to #166 are
written. Milestones 5 to 9
are sketches: their content can still change, and each gets its own detailed
page before its first issue is written. Their order was agreed by Hai on 2026-12-27; see
[The order, and what changed](#the-order-and-what-changed). Between
milestones 2 and 3 there is one short step that is not a milestone:
[skills for the work](#between-milestones-2-and-3-skills-for-the-work-done).

## The four things being built

|                    | Portable (one device) | Cloud (many machines) |
| ------------------ | --------------------- | --------------------- |
| **Key-value store** | Milestones 1 to 3, tuned in 6 | Milestones 7 and 8 |
| **Columnar database** | Milestones 4 and 5, tuned in 6 | Milestone 9 |

All four share one engine: buckets, bucket files and the IB-Tree.

## At a glance

| # | Milestone | At the end you can | State |
| - | --------- | ------------------ | ----- |
| 0 | Foundations | Run one issue through the factory, with unit, integration and end-to-end tests checked in CI | Done 2026-12-27 |
| 1 | Portable store, first working version | Open a store on a folder, put, get and scan keys, close it, reopen it, and measure it | Done 2026-12-27 |
| 2 | Portable store you can rely on | Delete keys, survive a crash, use it from the command line, on Linux, macOS and Windows | Done 2026-12-27 |
| | Skills for the work (a short step, not a milestone) | Have the agent run the tests and read the logs the same way every time | Done 2026-12-27 |
| 3 | Comparison, first part: the key-value store | See first numbers for the store against other open-source stores on the same workloads | Done 2026-12-28 |
| 4 | Portable columnar database | Keep a table with typed columns on one device, and query it by a range on an indexed column and for the nearest rows, also in a small SQL; use keys of more types in both stores | Planned 2027-01-01 |
| 5 | Comparison, second part: both stores | See, in one report, how the key-value store and the columnar database do against others | Sketch |
| 6 | Both portable stores, tuned | See both keep up with changing data, and see the comparison improve | Sketch |
| 7 | Cloud key-value store, one node | Talk to the store over the network | Sketch |
| 8 | Cloud key-value store, many nodes | Spread the data over several machines and lose one without losing data | Sketch |
| 9 | Cloud columnar database | Run the columnar database over several machines | Sketch |

## The order, and what changed

The portable versions come first because the cloud versions are built on them:
every node of a cloud store runs the same engine. The key-value store comes
before the columnar database because it is the smaller of the two and proves
the engine.

Hai set the order of milestones 3 to 6 on 2026-12-27:

- **The columnar database comes before the tuning.** Both stores index the
  same way: rows go into approximately sorted buckets, and the IB-Tree covers
  the buckets' ranges. They differ in how the data is laid out. The tuning
  lives in the shared engine, so doing it once, after both stores exist, tunes
  both. Tuning the key-value store alone first would mean doing it twice.
- **The comparison is in two parts.** The first part gives a feeling of where
  the key-value store stands, and is not the full study. The second part comes
  after the columnar database, so both stores are compared, not only one. Its
  results decide what is tuned first.

- **Skills for the work come right after milestone 2**, before the first
  comparison, so every later issue gains from them and the run of milestone 2
  is not interrupted.

Hai added two kinds of query on 2026-12-28, after the first comparison:

- **Wide range queries become a main test.** The papers measure queries that
  return 0.3% to 57% of the rows, and the first comparison had no scan wider
  than 1%. Milestone 5 gets scans at the papers' sizes.
- **Searches for the nearest values (k-NN)**, on one index and over several
  columns. The papers do not have them. They are in the sketch of
  milestone 4.

Hai changed three things on 2027-01-01, when milestone 4 was planned:

- **The faster checksum was built first**, before milestone 4, as issue
  #103. It is the first item of the tuning; see
  [what the first comparison asks of the tuning](#what-the-first-comparison-asks-of-the-tuning).
- **Queries over several columns are not in milestone 4.** A range on
  several columns and the nearest rows to a point in a few columns need an
  index on several keys, which is a different design from buckets built for
  one key. They are thought through on their own, and are in no milestone
  yet.
- **The engine takes keys of any type** with an order, in milestone 4, and
  the key-value store gets them too.

In the first version of this page the tuning was milestone 4 and the columnar
database milestone 5. What moved:

| Was | Is now |
| --- | ------ |
| 3, comparison with other databases | 3, its first part (the key-value store), and 5, its second part (both stores) |
| 4, portable store, tuned | 6, and it now tunes both stores |
| "More key types", a part of 4 | A part of 4, the columnar database, which needs them |
| 5, portable columnar database | 4 |
| 6, 7 and 8, the cloud versions | 7, 8 and 9, unchanged in content |

## Milestone 0: foundations (done)

The Rust workspace, the `pli-engine` crate with its first type, the `pli-e2e`
crate, CI with the jobs `check` and `e2e`, the mini factory's settings, the
[code layout rules](code-layout.md), and a protected `main`.

## Milestone 1: portable store, first working version (done)

A Rust library that stores keys the PLI way: keys go into buckets, a full
bucket is written to disk as it is, and an index over the buckets' key ranges
finds the buckets a lookup overlaps. Nothing is sorted and merged afterwards.

- Put, get by key, scan by key range; the newest value of a key wins.
- Data is on disk and is still there after closing and reopening.
- Several open buckets with their own key ranges, and the IB-Tree as the index.
- An end-to-end performance program that reports speed and files read.

Not in it: delete, crash recovery, more than one thread.
Detail: [`milestone-1.md`](milestone-1.md).

## Milestone 2: portable store you can rely on (done)

Detail: [`milestone-2.md`](milestone-2.md), with how the run went and the
numbers. Hai agreed to its choices on 2026-12-27, and its thirteen issues,
#38 to #50, were built and merged the same day.

- **Delete.** Removing a key, and what a scan shows afterwards.
- **Crash recovery.** A log of writes on disk, so a crash loses nothing that
  was acknowledged.
- **A command-line program** to open a store and put, get and scan from a
  terminal. End-to-end tests then run the real program.
- **Portable in fact.** CI on Linux, macOS and Windows, and a file format that
  is the same on all of them.
- **Several threads at once.** Several threads read and write at the same
  time. Writes are lined up and applied one at a time (Hai, 2026-12-27).

## Between milestones 2 and 3: skills for the work (done)

Asked for by Hai on 2026-12-27: the agent should not work out again, on every
task, how to run the tests or read a log. A skill is a short page of
instructions, kept in this repository, that the agent loads when the task
calls for it.

This step adds nothing to the stores, so it has no milestone number. It was
done once, after milestone 2 and before milestone 3. Detail, and how it went:
[`skills-step.md`](skills-step.md). The seven skills are in
`.claude/skills/`, and their issues are #76 to #82:

- **`run-tests`**: run the checks and the tests, with or without a Rust
  toolchain on the machine.
- **`run-bench`**: run the performance program and read its table.
- **`read-ci`**: read the state of CI, and tell a real failure from a job
  that GitHub cancelled because no machine was free, which is run again.
- **`run-factory`**: take one issue through the factory to a merged pull
  request, and know when to stop and ask.
- **`write-issues`**: turn the rows of a milestone page into issues the
  factory can build.
- **`sort-findings`**: sort the reviewer's findings into small ones, which
  go back to the factory, and decisions, which go to Hai.
- **`report-status`**: say where the work stands, in a few lines.

This repository is public, so a skill holds no password, key or private path.

## Milestone 3: comparison, first part: the key-value store (done)

Asked for by Hai on 2026-12-27: know how the store does against others, to
see where to improve it. This part is a first look, to get a feeling of where
the store stands. The full comparison is milestone 5. The detail is in
[`milestone-3.md`](milestone-3.md), which Hai agreed to on 2026-12-27; its
nine issues are #64 to #72.

- **A comparison program.** It runs the same workloads against this store and
  against each other store, through one small adapter per store. It is a
  crate of its own, `compare/`, so that the performance program in `bench/`,
  which runs on every pull request, does not carry other stores. The other
  stores are used by that crate only, never by the engine or the stores.
- **Workloads at a real size**: millions of keys in the three load patterns of
  milestone 1, then lookups and range scans.
- **What is measured**: load speed, lookup and scan time, bytes written to
  disk for each byte stored, disk space and memory.
- **When it runs.** It takes long, so it does not run on every pull request.
  It is started by hand, as its own CI workflow, and always runs all stores in
  the same run on the same machine, because numbers from different machines
  cannot be compared. The small performance job of milestone 1 stays on every
  pull request; it takes seconds.
- **The result**: a first report page in `docs/` with the tables.
- **What to expect.** The store is not tuned yet. On random keys a lookup
  reads about 16 bucket files today (see [`milestone-1.md`](milestone-1.md)),
  and the first numbers will show that.

Done on 2026-12-28. The report is [`comparison-1.md`](comparison-1.md): this
store against redb and RocksDB at 1 million and at 10 million keys, run on
GitHub's Linux machines. What it shows:

- **Lookups are far behind.** With 10 million random keys the store answers
  158 lookups a second, against 344,068 for redb and 70,197 for RocksDB. A
  lookup reads whole bucket files and keeps nothing in memory.
- **Loading is the strong side**: 3 to 8 times faster than redb, and as fast
  as RocksDB on random keys.
- **Bytes written** are 2.32 for each byte stored at every size. The other
  two write less at 1 million keys, and more at 10 million random keys.
- **Range queries, which the papers are about, were hardly tested.** The
  gap gets smaller as a scan gets wider. A side trial with scans of 1%, 10%
  and 30% of the keys found the store about 3 times slower than RocksDB at
  every width.

The list of where the store is behind, worst first, is in the report. It is
what the tuning of milestone 6 starts from.

Candidates. All are free and open source, and none needs a paid licence to
install or run. Licences as GitHub showed them on 2026-12-27:

| Store | Kind | Licence | For |
| ----- | ---- | ------- | --- |
| RocksDB | LSM tree, the papers' kind of baseline | GPLv2 or Apache 2.0, at the user's choice | milestone 3 |
| LevelDB | LSM tree, simpler | BSD 3-Clause | milestone 3 or 5 |
| LMDB | B-tree, memory-mapped | OpenLDAP Public License 2.8 | milestone 3 or 5 |
| redb | B-tree, written in Rust | Apache 2.0 | milestone 3 or 5 |
| sled | Log-structured, written in Rust | Apache 2.0 | milestone 3 or 5 |
| DuckDB | Columnar database on one device | MIT | milestone 5 |
| TiKV, FoundationDB | Distributed key-value stores | Apache 2.0 | milestone 8 |
| ClickHouse | Distributed columnar database | Apache 2.0 | milestone 9 |

Which of them are used is chosen when each part is planned in detail. The
first part uses RocksDB, as the LSM tree, and redb, as a B-tree store.

Learned indexes such as PGM-index (Apache 2.0) and ALEX (MIT) are index
structures, not stores. Comparing the IB-Tree with them belongs to milestone 6.

## Milestone 4: portable columnar database (in progress)

The PLI paper is about clustered indexes for databases, and the Min-Max and
LDI papers are about column stores, so this is the papers' own setting. The
detail is in [`milestone-4.md`](milestone-4.md), drafted on 2027-01-01 from
a voice call with Hai and merged at his word the same day.

How the papers index a column store. A table is split into groups of columns,
called projections. Each projection has one indexed column and its own index:
a row goes into the bucket for the interval that the indexed column's value
falls in, a full bucket is written to disk, and the IB-Tree records the
bucket's lowest and highest value. The LDI paper's experiments use three
projections of one table, of 29, 4 and 5 columns, indexed on three different
columns.

- **Tables with typed columns**, whole numbers, floating-point numbers and
  text, in projections, each with a PLI index on its indexed column.
- **Stored column by column** inside a bucket file, with a checksum for each
  column, so that a query that needs few columns reads less. The papers do
  not describe a layout, and the research code in `cpp/` has none.
- **Rows are inserted and deleted.** Every row has a row number, and a
  delete adds it to a list that every query skips. No bucket file changes,
  as PLI and PLI+ say.
- **Queries on one index**: the rows in a range of the indexed column of one
  projection, with chosen columns, and a count, a sum, the lowest, the
  highest or the average over them.
- **The k nearest values on one index** (k-NN), asked for by Hai on
  2026-12-28. The search reads the buckets around the value asked for and
  keeps the k nearest. It stops when no bucket that was not read has a range
  that can hold a nearer one. The key-value store gets it first.
- **Keys of any type with an order**, in the engine: `u64`, signed whole
  numbers, floating-point numbers and text. The key-value store gets them
  too.
- **Three ways to use it**: a Rust library, commands in `pli` with loading
  from a CSV file, and a small SQL.
- **The same engine** as the key-value store, and the same promises: a crash
  of the program loses nothing that was confirmed.
- **The performance program** gets a table workload.

Not in it: queries that use more than one index. A range on several columns
and the nearest rows to a point in a few columns were in the sketch of this
milestone. Hai moved them out on 2027-01-01. Two ways to build them are
written down in [`milestone-4.md`](milestone-4.md#left-for-later): several
indexes matched by row number, and one index on a key worked out from the
columns, such as a Z-order key or the distance of iDistance (Jagadish and
others, ACM TODS 2005).

## Milestone 5: comparison, second part: both stores (sketch)

- **The comparison program of milestone 3** gets columnar workloads, and an
  adapter for a columnar database on one device. DuckDB is the candidate.
- **The key-value comparison is run again** in the same run, with more of the
  candidate stores if the first part showed they are worth it.
- **Range queries at the papers' sizes**: scans of 1%, 10% and 30% of the
  keys, next to the lookups. The first part had no scan wider than 1%.
- **The nearest-value searches of milestone 4**: the k nearest keys against
  the key-value stores, and the nearest rows on one index against the
  columnar database.
- **The result**: one report page for both stores, and a list of where each is
  behind. That list sets the order of work in milestone 6.

## Milestone 6: both portable stores, tuned (sketch)

This is where the later papers come in. The work is in the shared engine, so
it serves the key-value store and the columnar database.

- **Interval tuning (LDI).** Bucket ranges that split and merge as the data
  drifts, as in Algorithm 1 of the LDI paper. Today that exists only in the
  Python prototype.
- **Merging buckets at low cost (Min-Max).** Rewriting the buckets whose keys
  spread too wide, and reclaiming the space of overwritten and deleted keys.
- **The index on disk**, for stores whose index does not fit in memory.
- **The comparison of milestone 5 is run again**, to show what the tuning
  gained, and the IB-Tree is compared with learned indexes.

### What the first comparison asks of the tuning

Added on 2026-12-28 at Hai's request, because the store does not do well
against the other stores yet. The numbers are in
[`comparison-1.md`](comparison-1.md). The order below is Claude's proposal;
Hai has not agreed to it, and it is set when this milestone is planned.
Item 1 is built; the table below shows the store before it.

Where the store stands against redb and RocksDB:

| What | Times slower |
| --- | --- |
| A lookup of one key | 83 to 2,249 |
| A scan of 100 keys | 13 to 372 |
| A scan of 10,000 keys | 2.3 to 7.8 |
| A scan of 10% or 30% of the keys, against RocksDB (side trial) | 2.9 to 3.1 |
| A scan of 10% or 30% of the keys, against redb (side trial) | 7.9 to 11.5 |
| Loading | 3 to 8 times faster than redb; 0.69 to 1.13 of RocksDB's speed |

**What was measured after the report: the checksum.** Claude timed the
parts of reading one bucket file of 1,000 entries (125,024 bytes), with a
small trial program outside the repository. It wrote 200 bucket files with
the engine's own `write_bucket_file` and took the median of 800 readings,
in a Docker container on a Mac with an ARM processor, on 2026-12-28.

| Part | Time |
| --- | ---: |
| `read_bucket_file`, all of it | 337 µs |
| of that, the checksum, as the engine computes it | 310 µs |
| Reading the bytes of the file alone | 32 µs |
| The same checksum, computed 8 bytes at a time with 8 tables | 54 µs |
| The same checksum, with the processor's CRC instruction | 15 µs |
| Copying the 1,000 entries into the sorted map of a scan | 70 µs |

So about nine tenths of the time of reading a bucket file is the checksum.
The faster ways give the same CRC-32, so the file format does not change.

The work, in the order Claude proposes:

1. **A faster checksum.** One function in the engine. What to expect, as
   estimates from the trial and not as measurements:
   - Reading a bucket file takes about 85 µs with 8 tables, or about 45 µs
     with the processor's instruction, in place of 337 µs.
   - A scan of 10% or 30% of the keys goes from about 3 times slower than
     RocksDB to about 1.3 to 1.7 times slower.
   - A lookup on sequential keys goes from about 380 µs to about 80 to
     120 µs. That is still 20 to 30 times slower than RocksDB, so items 2
     and 3 are needed for lookups.
   - Loading gains too. Every put is checksummed twice, once in the log and
     once in its bucket file, and the two take about a quarter of the time
     of a put.

   **Done on 2027-01-01**, before milestone 4, at Hai's word: issue #103,
   pull request #104. `crc32` now takes 8 bytes in one step, with 8 tables,
   and gives the same values, so no file format changed. The processor's
   CRC instruction is not used: on ARM it computes this CRC-32, on Intel
   and AMD processors it computes another CRC, and either needs `unsafe`
   code. It stays a possible later step.

   What was measured, on the code before and after the change, in a Docker
   container on a Mac with an ARM processor, on 2027-01-01. These are not
   runs of the workflow `Compare`, and their speeds cannot be set next to
   those of [`comparison-1.md`](comparison-1.md).

   `pli-compare` with 1 million keys, values of 100 bytes and at most 1,024
   open buckets, as in the side trial of the report; one run for each
   version, with 50 scans of each width and 1,000 lookups. Times slower
   than RocksDB at the median, before and after:

   | Pattern | Scan of 1% | Scan of 10% | Scan of 30% |
   | --- | ---: | ---: | ---: |
   | Sequential | 2.9, now 1.4 | 2.7, now 1.3 | 3.0, now 1.6 |
   | Random | 4.7, now 2.1 | 2.8, now 1.6 | 2.9, now 1.6 |
   | Drifting | 3.2, now 1.5 | 2.9, now 1.6 | 3.1, now 1.8 |

   - A scan of 10% or 30% of the keys is now 1.3 to 1.8 times slower than
     RocksDB, as the trial led to expect, and 4.4 to 6.2 times slower than
     redb, where it was 8.2 to 11.2 in the same run.
   - A lookup that finds its key took 385 µs at the median on sequential
     keys and takes 133 µs; on random keys 3,851 µs and now 1,281 µs.
     RocksDB takes 4 to 6 µs, so items 2 and 3 are still needed.
   - Loading: 14% to 24% more puts a second, from one run.

   `pli-bench` with 200,000 keys and its small values, twice for each
   version, both rounds alike and every count equal before and after: 8,100
   to 8,200 lookups a second on sequential keys became 17,700 to 18,000, 496
   to 499 on random keys became 1,044 to 1,073, and a scan of 100 keys went
   from 144 to 146 µs to 67 to 73 µs on sequential keys.
2. **Keep bucket files that were read in memory**, up to a size the user
   sets. A second read of a file then costs no reading and no checksum.
   Both other stores do this.
3. **Find one key without reading the whole file.** The entries of a file
   sorted by key, with a small table of positions, and a checksum for each
   part, so that a lookup reads and checks one part. This needs a new
   version of the bucket file. A filter for each file, which says that a
   key is certainly not in it, lets a lookup on random keys skip most of
   the files whose ranges hold the key. Judged from the times, those are
   about 10 to 20 files. A filter does not help a range scan.
4. **Fewer files for one key**, which is the papers' own tuning: the
   interval tuning of LDI and the merging of Min-Max, the first two items
   of this milestone. On random keys a lookup takes 10 times as long as on
   sequential keys at 1 million keys, and 20 times at 10 million.
5. **A scan without the sorted map.** A scan copies every entry it reads
   into a sorted map and then into a list. The map alone is 70 µs for
   1,000 entries, one of the larger parts that are left of a wide scan
   after item 1.
6. **The second write.** The store writes 2.32 bytes for each byte stored,
   because every put goes to the log and to a bucket file. At 1 million
   keys that is more than both other stores write.
7. **Space on disk.** An entry of 108 bytes takes 125 on disk: the bucket
   file adds a sequence number of 8 bytes, a kind of 1 byte and a length
   of 8 bytes. A shorter length would save about 7 of those bytes, which
   is more than half of the 8% to 10% that the store is above RocksDB.

**How the tuning is judged.** The comparison of milestone 5 is run before
and after, with the wide range scans and the nearest-value searches that
milestone 5 adds. Claude proposes these aims, to be set with Hai when the
milestone is planned:

- **Wide range queries: level with RocksDB or ahead.** This is what the
  papers claim, so it is the aim that matters most.
- **Loading: ahead of redb and level with RocksDB**, as now or better.
- **A lookup of one key: no longer hundreds of times behind.** The design
  is not made for it, but a key-value store is asked for single keys.

## Milestone 7: cloud key-value store, one node (sketch)

- A server program that wraps the portable store and answers put, get and scan
  over the network.
- A client library, and end-to-end tests that start a real server.
- The design choices of the distributed version are made here, before the
  code: how data is partitioned, how it is replicated, and what consistency a
  reader gets.

## Milestone 8: cloud key-value store, many nodes (sketch)

- Data partitioned over several nodes by key range.
- Each partition kept on more than one node.
- A node can fail and come back without losing data.
- End-to-end tests that run several nodes and stop one.

## Milestone 9: cloud columnar database (sketch)

- The columnar database on the partitioning and replication built in
  milestone 8.
- A query that runs on several nodes and puts the answers together.
- End-to-end tests with a table spread over several nodes.

## How a milestone is run

1. Its detailed page is written and Hai agrees to it.
2. Each row of that page becomes one GitHub issue with the label `factory` and
   a "Done when" list that names its tests.
3. The mini factory takes the issues one at a time, in order. It merges a
   change once its checks, the agent review and CI have passed. A change to CI
   or to the factory's settings waits for Hai.
4. The run stops at the first issue that fails or ends as a draft, so later
   issues are not built on a fault.
5. When the last issue is merged, this page and the roadmap are updated.
