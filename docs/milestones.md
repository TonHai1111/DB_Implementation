# Milestones: the big picture

The [roadmap](roadmap.md) says what is being built and why: a key-value store
and a columnar database on the PLI ideas, each in a portable version and a
cloud version. This page breaks that into milestones, in the order they are
built. Each milestone ends with something a person can use and measure.

Written 2026-12-27. Milestone 1 is built; its page is
[`milestone-1.md`](milestone-1.md). Milestone 2 is planned in detail in
[`milestone-2.md`](milestone-2.md). Milestones 3 to 8 are sketches: their
content and order can still change, and each gets its own detailed page before
its first issue is written.

## The four things being built

|                    | Portable (one device) | Cloud (many machines) |
| ------------------ | --------------------- | --------------------- |
| **Key-value store** | Milestones 1 to 4     | Milestones 6 and 7    |
| **Columnar database** | Milestone 5         | Milestone 8           |

All four share one engine: buckets, bucket files and the IB-Tree.

## At a glance

| # | Milestone | At the end you can | State |
| - | --------- | ------------------ | ----- |
| 0 | Foundations | Run one issue through the factory, with unit, integration and end-to-end tests checked in CI | Done 2026-12-27 |
| 1 | Portable store, first working version | Open a store on a folder, put, get and scan keys, close it, reopen it, and measure it | Done 2026-12-27 |
| 2 | Portable store you can rely on | Delete keys, survive a crash, use it from the command line, on Linux, macOS and Windows | Planned, issues #38 to #50 |
| 3 | Comparison with other databases | See, in one report, how the store does against other open-source stores on the same workloads | Sketch |
| 4 | Portable store, tuned | See it keep up with changing data, and see the comparison improve | Sketch |
| 5 | Portable columnar database | Keep a table with typed columns on one device, and query it by a range on an indexed column | Sketch |
| 6 | Cloud key-value store, one node | Talk to the store over the network | Sketch |
| 7 | Cloud key-value store, many nodes | Spread the data over several machines and lose one without losing data | Sketch |
| 8 | Cloud columnar database | Run the columnar database over several machines | Sketch |

The portable versions come first because the cloud versions are built on them:
every node of a cloud store runs the same engine. The key-value store comes
before the columnar database because it is the smaller of the two and proves
the engine.

The order of milestones 3 to 8 is a first proposal (Claude's). Hai added the
columnar database and the comparison to the plan on 2026-12-27 and has not
yet said where they come in the order. The comparison is placed after
milestone 2, when the store is safe against a crash as the others are, so the
comparison is fair, and before the tuning, so its results decide what is
tuned first.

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

## Milestone 2: portable store you can rely on (planned)

Detail: [`milestone-2.md`](milestone-2.md). Hai agreed to its choices on
2026-12-27, and its thirteen issues are #38 to #50.

- **Delete.** Removing a key, and what a scan shows afterwards.
- **Crash recovery.** A log of writes on disk, so a crash loses nothing that
  was acknowledged.
- **A command-line program** to open a store and put, get and scan from a
  terminal. End-to-end tests then run the real program.
- **Portable in fact.** CI on Linux, macOS and Windows, and a file format that
  is the same on all of them.
- **Several threads at once.** Several threads read and write at the same
  time. Writes are lined up and applied one at a time (Hai, 2026-12-27).

## Milestone 3: comparison with other databases (sketch)

Asked for by Hai on 2026-12-27: know how the store does against others, to
see where to improve it.

- **A comparison program.** It runs the same workloads against this store and
  against each other store, through one small adapter per store. It lives with
  the performance program in `bench/`. The other stores are used by that crate
  only, never by the engine or the stores.
- **Workloads at a real size**: millions of keys in the three load patterns of
  milestone 1, then lookups and range scans.
- **What is measured**: load speed, lookup and scan time, bytes written to
  disk for each byte stored, disk space and memory.
- **When it runs.** It takes long, so it does not run on every pull request.
  It is started by hand, as its own CI workflow, and always runs all stores in
  the same run on the same machine, because numbers from different machines
  cannot be compared. The small performance job of milestone 1 stays on every
  pull request; it takes seconds.
- **The result**: a report page in `docs/` with the tables, and a list of
  where this store is behind. That list sets the order of work in milestone 4.

Candidates. All are free and open source, and none needs a paid licence to
install or run. Licences as GitHub showed them on 2026-12-27:

| Store | Kind | Licence | For |
| ----- | ---- | ------- | --- |
| RocksDB | LSM tree, the papers' kind of baseline | GPLv2 or Apache 2.0, at the user's choice | this milestone |
| LevelDB | LSM tree, simpler | BSD 3-Clause | this milestone |
| LMDB | B-tree, memory-mapped | OpenLDAP Public License 2.8 | this milestone |
| redb | B-tree, written in Rust | Apache 2.0 | this milestone |
| sled | Log-structured, written in Rust | Apache 2.0 | this milestone |
| DuckDB | Columnar database on one device | MIT | milestone 5 |
| TiKV, FoundationDB | Distributed key-value stores | Apache 2.0 | milestone 7 |
| ClickHouse | Distributed columnar database | Apache 2.0 | milestone 8 |

Which of them are used is chosen when this milestone is planned in detail. A
first set could be RocksDB, as the LSM tree, and one B-tree store.

Learned indexes such as PGM-index (Apache 2.0) and ALEX (MIT) are index
structures, not stores. Comparing the IB-Tree with them belongs to milestone 4.

## Milestone 4: portable store, tuned (sketch)

This is where the later papers come in.

- **Interval tuning (LDI).** Bucket ranges that split and merge as the data
  drifts, as in Algorithm 1 of the LDI paper. Today that exists only in the
  Python prototype.
- **Merging buckets at low cost (Min-Max).** Reclaiming the space of
  overwritten and deleted keys.
- **The comparison of milestone 3 is run again**, to show what the tuning
  gained.
- **More key types** than `u64`: signed integers, floating point, strings.
- **The index on disk**, for stores whose index does not fit in memory.

## Milestone 5: portable columnar database (sketch)

The PLI paper is about clustered indexes for databases, and the LDI paper is
about column stores, so this is the papers' own setting.

- **Tables with typed columns**, stored column by column, not row by row.
- **A PLI index on a chosen column.** Rows are grouped into buckets by that
  column's value, approximately sorted, so a query with a range on it reads
  few buckets.
- **Queries**: select some columns of the rows where the indexed column is in
  a range, and simple sums and counts over them.
- **The same engine** as the key-value store. What the engine must learn for
  columns (several values per row, a column file format) is designed at the
  start of this milestone.
- **The performance program** gets a columnar workload, and the comparison
  gets a columnar database to compare with.

## Milestone 6: cloud key-value store, one node (sketch)

- A server program that wraps the portable store and answers put, get and scan
  over the network.
- A client library, and end-to-end tests that start a real server.
- The design choices of the distributed version are made here, before the
  code: how data is partitioned, how it is replicated, and what consistency a
  reader gets.

## Milestone 7: cloud key-value store, many nodes (sketch)

- Data partitioned over several nodes by key range.
- Each partition kept on more than one node.
- A node can fail and come back without losing data.
- End-to-end tests that run several nodes and stop one.

## Milestone 8: cloud columnar database (sketch)

- The columnar database on the partitioning and replication built in
  milestone 7.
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
