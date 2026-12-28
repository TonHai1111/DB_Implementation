# Milestone 1: portable store, first working version

Part of the [milestones](milestones.md). Agreed with Hai on 2026-12-27.
State: done on 2026-12-27. All twelve issues are built and merged. The twelve
issues are #14 to #25 on GitHub,
grouped under the milestone "Milestone 1: portable store, first working
version". The text of each issue is the specification; the table below is the
summary.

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
| Key and value types | Keys are `u64`. Values are byte strings. | More key types come with the columnar database, in milestone 4. |
| How bucket ranges start, with no history | One open bucket covers all keys. Each time an open bucket is flushed, its range is split at the median of the keys it held, until a fixed number of open buckets is reached. | The research code seeds ranges from a history file. Tuning as the data drifts (LDI) is milestone 6. |
| Crash safety | None yet. Data is safe after a clean `close`. A crash loses what was still in memory. | Crash recovery in milestone 2. |
| What can fail a change in the performance test | Exact counts only: files read per query, files on disk, bytes on disk. Timings are reported, never a reason to fail. | The comparison with other databases starts in milestone 3. |

Also for this milestone: one thread, no delete.

## The issues, in order

Each row becomes one GitHub issue. Each builds on the ones before it, so they
run in this order, one at a time.

| # | GitHub | Issue | What it adds | End-to-end test |
| - | ------ | ----- | ------------ | --------------- |
| 1 | #14 | The `local` crate with a `Store` in memory | Crate `pli-local` in `local/`: `Store::open(folder)`, `put`, `get`, `close`, and its error type. Data is kept in memory only. | Put a key, get it back; a missing key gives nothing. |
| 2 | #15 | Engine: the bucket | `Bucket` in `pli-engine`: holds entries in arrival order up to a capacity, knows its key range as an `Interval`, and finds a key. Every entry carries a sequence number; the highest one is the newest. | The bucket used through the engine's public API, the way a store will use it. |
| 3 | #16 | Engine: the bucket file | Write a bucket to a file and read it back: a header with a format version, the entries, and a checksum. A damaged file is an error, never wrong data. | Write a bucket to a temporary folder and read it back; a damaged file is refused. |
| 4 | #17 | Engine: a simple range index | `IntervalIndex`: add a bucket's range, and list the buckets whose range overlaps a given range. A plain list inside for now. | An index over a few hundred bucket ranges, checked against a direct comparison of every range. |
| 5 | #18 | The store writes full buckets to disk | A full bucket becomes a file in the store's folder and an entry in the index. Every put gets a growing sequence number. `get` looks in memory and in the bucket files the index names. The bucket capacity is an option. | Put 10,000 keys with a small bucket capacity, get every one back, and see bucket files in the folder. |
| 6 | #19 | Updates: the newest value wins | `get` returns the value with the highest sequence number, wherever the old and the new value are, and each case is tested. | Overwrite keys so that old values are on disk and new ones in memory, and the other way round. |
| 7 | #20 | Scan a key range | `scan(range)` returns the entries whose keys are in the range, sorted by key, one per key, the newest value. | Scan ranges over data in memory and on disk and compare with the expected list. |
| 8 | #21 | Reopen | `close` writes the open bucket and a list of all bucket files with their ranges. `open` on an existing folder loads it. A missing or damaged list is an error. | Write, close, reopen, read everything back; write more and reopen again. |
| 9 | #22 | The performance program | Crate `pli-bench` in `bench/`: loads a chosen number of keys in three patterns (sequential, uniform random, drifting), runs point lookups and narrow scans, and prints one table: puts per second, lookups per second, scan time, files on disk, bytes on disk. Files read per query joins the table in issue 10. The same seed gives the same keys. | A small run finishes, and its exact counts match the expected values. |
| 10 | #23 | Several open buckets with their own ranges | The store keeps up to a fixed number of open buckets. A key goes to the bucket that owns its part of the key space. Ranges split at the median on flush. The store counts the files it reads, and the performance table shows it. The ranges are saved and reloaded on reopen. | On 100,000 uniform random keys, a scan of one hundredth of the key range reads at most a quarter of the bucket files with 16 open buckets, and at least nine tenths of them with one. |
| 11 | #24 | The IB-Tree as the index | `IntervalIndex` becomes an interval B-tree, as in `cpp/src/IBTree/`: nodes keep the highest key below them, so a search skips whole subtrees. Same functions as before. | Same answers as the simple index on random ranges; the performance counts are no worse. |
| 12 | #25 | Performance in CI | A CI job named `perf` runs the performance program at a fixed small size on every pull request and saves its table with the run. | None: this is a change to CI. Hai merges it. |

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

## How the run went

The mini factory took the twelve issues one after another on 2026-12-27, in
about an hour and a quarter, where the plan had guessed two and a half hours. Every one passed the project's checks on the first
try. Eleven were approved on the first review, and one (updates, #19) on the
second, after the reviewer asked for changes. The factory merged issues 1 to
11 itself, each after its checks, the agent review and both CI jobs had
passed. Issue 12 changes the CI workflow, so the factory left it for a person,
and Hai had it merged the same day. No run failed or ended as a draft.

## First numbers

One run of `pli-bench` for each load pattern on `main` after issue 11, in the
factory's container on a Mac: 200,000 keys, buckets of 1,000 entries, 16 open
buckets, 1,000 lookups and 100 scans of 100 keys. The counts are exact. The
timings are from single runs and are only a rough guide.

| Load pattern | Bucket files | Files read per lookup | Files read per scan | Puts per second | Lookups per second | Average scan |
| ------------ | ------------ | --------------------- | ------------------- | --------------- | ------------------ | ------------ |
| Sequential | 200 | 1.00 | 1.12 | 7.9 million | 8,913 | 0.13 ms |
| Random | 207 | 16.02 | 16.14 | 6.3 million | 559 | 1.84 ms |
| Drifting | 200 | 1.00 | 1.14 | 7.9 million | 8,706 | 0.14 ms |

What issue 10 changed, on random keys: with one open bucket every bucket file
spans the whole key range, so a lookup read all 200 files (41 lookups per
second, 24.9 ms per scan). With 16 open buckets it reads 16.

What the numbers say for later milestones:

- Random keys still cost 16 files per lookup, because the 16 key ranges stop
  splitting once the limit of open buckets is reached. Narrower files need the
  tuning of milestone 6.
- A lookup reads a whole bucket file to find one key. Nothing inside a file
  helps to find it.
- Every lookup opens and reads its files again. Nothing is kept in memory
  between lookups.

## When the milestone is done

- All twelve issues are merged.
- The performance table has been produced once on `main`, and its numbers are
  written into this page as the starting point for milestone 2.
- [`milestones.md`](milestones.md) and the [roadmap](roadmap.md) say so.
