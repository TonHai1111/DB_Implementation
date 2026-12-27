# Milestones: the big picture

The [roadmap](roadmap.md) says what is being built and why: two key-value
stores on the PLI ideas, a portable one and a cloud one. This page breaks that
into milestones, in the order they are built. Each milestone ends with
something a person can use and measure.

Written 2026-12-27. Milestone 1 is planned in detail in
[`milestone-1.md`](milestone-1.md). Milestones 2 to 5 are sketches: their
content and order can still change, and each gets its own detailed page before
its first issue is written.

## At a glance

| # | Milestone | At the end you can | State |
| - | --------- | ------------------ | ----- |
| 0 | Foundations | Run one issue through the factory, with unit, integration and end-to-end tests checked in CI | Done 2026-12-27 |
| 1 | Portable store, first working version | Open a store on a folder, put, get and scan keys, close it, reopen it, and measure it | Planned |
| 2 | Portable store you can rely on | Delete keys, survive a crash, use it from the command line, on Linux, macOS and Windows | Sketch |
| 3 | Portable store, tuned | See it keep up with changing data, and compare it with an LSM tree as in the papers | Sketch |
| 4 | Cloud store, one node | Talk to the store over the network | Sketch |
| 5 | Cloud store, many nodes | Spread the data over several machines and lose one without losing data | Sketch |

The portable store comes first because the cloud store is built on it: every
node of the cloud store runs the same engine.

## Milestone 0: foundations (done)

The Rust workspace, the `pli-engine` crate with its first type, the `pli-e2e`
crate, CI with the jobs `check` and `e2e`, the mini factory's settings, the
[code layout rules](code-layout.md), and a protected `main`.

## Milestone 1: portable store, first working version

A Rust library that stores keys the PLI way: keys go into buckets, a full
bucket is written to disk as it is, and an index over the buckets' key ranges
finds the buckets a lookup overlaps. Nothing is sorted and merged afterwards.

- Put, get by key, scan by key range; the newest value of a key wins.
- Data is on disk and is still there after closing and reopening.
- Several open buckets with their own key ranges, and the IB-Tree as the index.
- An end-to-end performance program that reports speed and files read.

Not in it: delete, crash recovery, more than one thread.
Detail: [`milestone-1.md`](milestone-1.md).

## Milestone 2: portable store you can rely on (sketch)

- **Delete.** Removing a key, and what a scan shows afterwards.
- **Crash recovery.** A log of writes on disk, so a crash loses nothing that
  was acknowledged.
- **A command-line program** to open a store and put, get and scan from a
  terminal. End-to-end tests then run the real program.
- **Portable in fact.** CI on Linux, macOS and Windows, and a file format that
  is the same on all of them.
- **Readers while writing.** One writer and several readers at once.

## Milestone 3: portable store, tuned (sketch)

This is where the later papers come in.

- **Interval tuning (LDI).** Bucket ranges that split and merge as the data
  drifts, as in Algorithm 1 of the LDI paper. Today that exists only in the
  Python prototype.
- **Merging buckets at low cost (Min-Max).** Reclaiming the space of
  overwritten and deleted keys.
- **An LSM tree baseline** in the performance program, so the store is compared
  the way the papers compare it.
- **More key types** than `u64`: signed integers, floating point, strings.
- **The index on disk**, for stores whose index does not fit in memory.

## Milestone 4: cloud store, one node (sketch)

- A server program that wraps the portable store and answers put, get and scan
  over the network.
- A client library, and end-to-end tests that start a real server.
- The design choices of the distributed version are made here, before the
  code: how data is partitioned, how it is replicated, and what consistency a
  reader gets.

## Milestone 5: cloud store, many nodes (sketch)

- Data partitioned over several nodes by key range.
- Each partition kept on more than one node.
- A node can fail and come back without losing data.
- End-to-end tests that run several nodes and stop one.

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
