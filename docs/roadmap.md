# Roadmap: a key-value store and a columnar database built on PLI

Status: the foundations and the portable key-value store are built
(milestones 0, 1 and 2, done 2026-12-27): it deletes, survives a crash, has a
command-line program, runs on Linux, macOS and Windows, and takes several
threads. A first comparison with redb and RocksDB is done too (milestone 3,
2026-12-28, [`comparison-1.md`](comparison-1.md)): the store loads fast, and
its lookups are far behind. It is not tuned yet. Everything else is still a
plan.
Written 2026-12-26 from what Hai said that day, and extended on 2026-12-27.

## The plan

Build two versions of a database. Both are key-value stores, and both use the
ideas from the PLI, PLI+, Min-Max and LDI papers: data goes into approximately
sorted buckets, and an interval B-tree over the bucket ranges replaces the
sort-merge phase of an LSM tree.

1. **Portable (local) version.** A key-value store that runs on a single device.
2. **Cloud (distributed) version.** A key-value store that runs across machines.

Added by Hai on 2026-12-27: next to the key-value store, also a **columnar
database**, in both versions, local and cloud. It uses the same ideas and the
same engine. So there are four things to build: a key-value store and a
columnar database, each portable and cloud.

The work starts from `main`. The reorganized layout was merged into `main` on
2026-12-26 (pull request #2) as the starting point, before it was built or run.

## Decisions (2026-12-26)

- **Language: Rust.** The two key-value stores are written in Rust. Hai's
  reasons: Rust is new to him and he wants to learn it on a real project, and
  his C++ dates from a long time ago. So the stores are new code. The C++ and
  Python in this repository stay as the papers' research code and as the
  reference for the design.
- **Workflow tool: Sandcastle.** The mini-factory is built with Sandcastle
  (`@ai-hero/sandcastle`), which runs coding agents in isolated containers,
  working through a backlog of issues on branches.

## Decisions (2026-12-27)

- **Structure: one repository, one Cargo workspace.** See "Repository
  structure" below and [`code-layout.md`](code-layout.md).
- **Who merges: the factory.** Once the project's checks, the agent review and
  CI have all passed, the factory merges the pull request, and no person reads
  it first. The factory does not merge a draft, a conflict, or a change to
  `.sandcastle/` or `.github/`; those wait for Hai. The setting is `merge` in
  `.sandcastle/factory.json`.

## How the work will be done

Not in one go. Changes go through a guarded workflow kept in its own repository
(`mini-factory`, private for now): one small issue at a time, each one built,
tested and independently reviewed, with its pull request watched until it is
merged. This repository is its first customer. Its settings for this
repository are in `.sandcastle/`.

The first job through it (decided 2026-12-26): set up the Rust project
skeleton with a first test and CI. The workflow can only check what the project
can check, so the build, the tests and CI come before any feature work.

The earlier idea was to start by building and testing the existing C++ on Linux.
With the stores written in Rust, that is no longer the first step, and the C++
remains unbuilt since the reorganization.

## What the current code already gives us

With Rust chosen, this is a design reference, not code to extend.

- `cpp/src/PLIDB.h` is already shaped like a key-value store: `Put(key, value)`
  and `Get(interval, ...)`, with integer, double, float and string keys.
  `Get` takes a key interval, so a point lookup and a range scan are the same call.
- `cpp/src/` itself does not talk to PostgreSQL. Only the experiment driver
  (`cpp/tests/PLIPlus_test.cc`) reads its input rows from PostgreSQL.
- It is research code: Linux only, no tests, and not yet built or run since the
  reorganization.
- LDI's interval tuning (Algorithm 1) exists only in the Python prototype
  (`python/pli/IBPlusTree.py`, `reShape`), not in C++.

## Repository structure

**Decided 2026-12-27: one repository, one Cargo workspace, with the cloud
version built on top of the local one.** The rules for where source and tests
go are in [`code-layout.md`](code-layout.md).

The question on 2026-12-26 was: two repositories, or one? The reasons for one:

- A distributed key-value store is normally a layer over a single-node storage
  engine: partitioning, replication and routing on top, the same engine on each
  node. So the cloud version needs the local version as a library. It is not a
  second copy of it.
- Two repositories, or two long-lived branches that never merge, would each
  carry their own copy of the engine. Every fix would then have to be made twice.
- One repository with separate folders keeps one engine and lets both versions
  be changed and tested together, for example:

  ```
  engine/   buckets, IB-Tree, IB+-Tree, file format (shared)
  local/    the portable store: API, packaging
  cloud/    the distributed layer, depends on engine/
  ```

  In Rust this is one Cargo workspace with a crate for each.

- Splitting into two repositories later is cheap and keeps history. Merging two
  diverged repositories back is not. So start with one, and split only when the
  two versions need separate releases or separate owners.

The earlier plan was one branch per version, split from `reorganize`. Branches
still work for building each version, as long as they merge back into `main` and
the engine is not forked.

## Milestones

The order in which the stores are built is in [`milestones.md`](milestones.md):
foundations (done), the portable key-value store in two milestones (done), a
first comparison against other databases (done), the portable columnar
database, the comparison for both stores, the tuning of both, then the cloud
versions. The first three have a page each:
[`milestone-1.md`](milestone-1.md), [`milestone-2.md`](milestone-2.md) and
[`milestone-3.md`](milestone-3.md), with the report of the comparison in
[`comparison-1.md`](comparison-1.md). The portable columnar database is
planned in [`milestone-4.md`](milestone-4.md).

## Open questions

Each is placed in a milestone, where it gets answered before the code.

- What "portable" must cover: which devices and operating systems
  (milestone 2).
- Delete, crash recovery, and several threads reading and writing
  (milestone 2). Updates are in milestone 1.
- Which databases the stores are compared with (milestones 3 and 5).
- How LDI's interval tuning is ported into the engine (milestone 6).
- What the columnar database covers: which column types and which queries,
  and how a bucket file lays out columns (milestone 4). Answered in
  [`milestone-4.md`](milestone-4.md).
- How a query uses an index on several columns: a range on several columns,
  and the nearest rows to a point in a few columns. In no milestone yet.
- Which skills the agent gets for this repository (the step between
  milestones 2 and 3).
- Design of the distributed version: partitioning, replication, consistency
  (milestone 7).
