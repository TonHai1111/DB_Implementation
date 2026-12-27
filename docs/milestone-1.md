# Milestone 1: portable store, first working version

Part of the [milestones](milestones.md). Agreed with Hai on 2026-12-27.
State: planned. No issue of this milestone exists on GitHub yet.

## The goal

A Rust library that a program opens on a folder and uses as a key-value store:

```
open(folder)  ->  put(key, value)  ->  get(key)  ->  scan(key range)  ->  close
```

and after `close`, `open` on the same folder gives the same data back.

It stores data the way the research code in `cpp/src/` does:

- A key goes into an open **bucket** in memory. A bucket holds entries in the
  order they arrive and knows the range of its keys.
- A full bucket is written to disk as one file, as it is. It is never sorted
  and merged with others afterwards.
- An **index over the buckets' key ranges** answers "which buckets can hold
  keys in this range?". A lookup reads only those bucket files.
- With **several open buckets**, each owning a part of the key space, the
  buckets on disk get narrow ranges, so a lookup reads few files.

## Choices made for this milestone

Claude recommended these and Hai accepted the plan with them on 2026-12-27.

| Choice | Decision | Later |
| ------ | -------- | ----- |
| Key and value types | Keys are `u64`. Values are byte strings. | More key types in milestone 4. |
| How bucket ranges start, with no history | One open bucket covers all keys. Each time an open bucket is flushed, its range is split at the median of the keys it held, until a fixed number of open buckets is reached. | The research code seeds ranges from a history file. Tuning as the data drifts (LDI) is milestone 4. |
| Crash safety | None yet. Data is safe after a clean `close`. A crash loses what was still in memory. | Crash recovery in milestone 2. |
| What can fail a change in the performance test | Exact counts only: files read per query, files on disk, bytes on disk. Timings are reported, never a reason to fail. | The comparison with other databases is milestone 3. |

Also for this milestone: one thread, no delete.

## The issues, in order

Each row becomes one GitHub issue. Each builds on the ones before it, so they
run in this order, one at a time.

| # | Issue | What it adds | End-to-end test |
| - | ----- | ------------ | --------------- |
| 1 | The `local` crate with a `Store` in memory | Crate `pli-local` in `local/`: `Store::open(folder)`, `put`, `get`, `close`, and its error type. Data is kept in memory only. | Put a key, get it back; a missing key gives nothing. |
| 2 | Engine: the bucket | `Bucket` in `pli-engine`: holds entries in arrival order up to a capacity, knows its key range as an `Interval`, finds a key (the latest entry wins). | None of its own: no user can reach it yet. Covered by issue 5's test. |
| 3 | Engine: the bucket file | Write a bucket to a file and read it back: a header with a format version, the entries, and a checksum. A damaged file is an error, never wrong data. | Write a bucket to a temporary folder and read it back; a damaged file is refused. |
| 4 | Engine: a simple range index | `IntervalIndex`: add a bucket's range, and list the buckets whose range overlaps a given range. A plain list inside for now. | None of its own. Covered by issue 5's test. |
| 5 | The store writes full buckets to disk | A full bucket becomes a file in the store's folder and an entry in the index. `get` looks in memory, then in the bucket files the index names. The bucket capacity is an option. | Put 10,000 keys with a small bucket capacity, get every one back, and see bucket files in the folder. |
| 6 | Updates: the newest value wins | Every put gets a growing sequence number, stored with the entry. `get` returns the value with the highest one, wherever it is. | Overwrite keys so that old values are on disk and new ones in memory, and the other way round. |
| 7 | Scan a key range | `scan(range)` returns the entries whose keys are in the range, sorted by key, one per key, the newest value. | Scan ranges over data in memory and on disk and compare with the expected list. |
| 8 | Reopen | `close` writes the open bucket and a list of all bucket files with their ranges. `open` on an existing folder loads it. A missing or damaged list is an error. | Write, close, reopen, read everything back; write more and reopen again. |
| 9 | The performance program | Crate `pli-bench` in `bench/`: loads a chosen number of keys in three patterns (sequential, uniform random, drifting), runs point lookups and narrow scans, and prints one table: puts per second, lookups per second, scan time, files read per query, files on disk, bytes on disk. The same seed gives the same keys. | A small run finishes, and its exact counts match the expected values. |
| 10 | Several open buckets with their own ranges | The store keeps up to a fixed number of open buckets. A key goes to the bucket that owns its part of the key space. Ranges split at the median on flush. The store counts the files it reads. The ranges are saved and reloaded on reopen. | On uniform random keys, a narrow scan reads a small part of the bucket files, where before it read all of them. The bound is set in the issue. |
| 11 | The IB-Tree as the index | `IntervalIndex` becomes an interval B-tree, as in `cpp/src/IBTree/`: nodes keep the highest key below them, so a search skips whole subtrees. Same functions as before. | Same answers as the simple index on random ranges; the performance counts are no worse. |
| 12 | Performance in CI | A CI job named `perf` runs the performance program at a fixed small size on every pull request and saves its table with the run. | None: this is a change to CI. Hai merges it. |

Rules that apply to every issue come from [`code-layout.md`](code-layout.md):
unit tests in the same file as the code, an integration test for behaviour a
user of the crate relies on, an end-to-end test for every change in behaviour,
and the layout page kept current.

## How it is run

- The mini factory takes one issue at a time, about ten minutes each. The
  whole milestone is roughly two and a half hours if nothing fails.
- Issues 1 to 11 change only code and documents, so the factory merges each
  one once its checks, the agent review and CI have passed.
- Issue 12 changes the CI workflow. The factory stops there, and Hai merges.
- The run stops at the first issue that fails or ends as a draft.
- New dependencies are kept few, and each is named in its issue.

## When the milestone is done

- All twelve issues are merged.
- The performance table has been produced once on `main`, and its numbers are
  written into this page as the starting point for milestone 2.
- [`milestones.md`](milestones.md) and the [roadmap](roadmap.md) say so.
