# Milestone 2: portable store you can rely on

Part of the [milestones](milestones.md). Drafted by Claude on 2026-12-27 at
Hai's request. State: draft. Hai has decided two of the choices below (how
many users at once, and the program's name) and not yet the other three. No issue of this milestone
exists on GitHub.

It builds on [milestone 1](milestone-1.md), which was built on 2026-12-27. This
page was checked against that code the same day: issues 2 and 9 are smaller
than first drafted, because part of their work is already there.

## The goal

After milestone 1 the store works when everything goes well. After this one
it also holds up when things go wrong, and it can be used without writing
Rust:

- A key can be **deleted**.
- A **crash** loses nothing the store had confirmed.
- Two programs cannot damage a store by opening it at the same time.
- There is a **command-line program**.
- It runs on **Linux, macOS and Windows**, and a store written on one is
  readable on the others.
- Several threads can **read and write at the same time**. Their writes are
  lined up and applied one at a time.

## Choices to make

These are Claude's recommendations. They are Hai's to decide. The last two were
decided by Hai on 2026-12-27; the first three are open.

| Choice | Recommendation | Why |
| ------ | -------------- | --- |
| What "portable" covers | Linux, macOS and Windows, on desktop and server machines. Phones and small devices are not in this milestone. | These three can be tested in CI today. |
| How delete works | A delete is written like a put, as an entry that says "this key is gone". `get` and `scan` skip the key. The space is given back later, when buckets are merged (milestone 4). | It keeps the rule that a bucket file is never changed after it is written. |
| What a crash may lose | Nothing that was confirmed, if the program crashes. If the whole machine loses power, the last moments may be lost, unless the store is opened with the option to force every write to disk, which is slower. | This is the usual default of stores of this kind, and the option is there for those who need more. |
| How many users at once (decided) | One program per store folder. Inside it, several threads may read and several may write at the same time. The store lines the writes up and applies them one at a time; they do not run in parallel. | Many callers with one writer underneath is cheap to build and is how LevelDB and RocksDB do it. Writes that really run in parallel are a much bigger job, and are not planned for the portable store. |
| The program's name (decided) | `pli`, said as the three letters P, L, I. | Short, and it is the name of the idea, from the PLI and PLI+ papers. The crates already carry it. |

## How crash recovery works

- Every put and delete is first added to the end of a **log file**, with a
  checksum, and only then confirmed.
- When the entries of the log are safely in bucket files, the log is cut.
- On `open`, whatever the log holds that the bucket files do not is put back.
  A half-written last record is detected by its checksum and dropped; it was
  never confirmed.
- Bucket files and the list of buckets are written under a temporary name and
  renamed when complete, so a crash never leaves a half-written file under a
  real name.

## How several threads write

- Any thread may call `put` or `delete`. The calls are lined up, and one is
  applied at a time, so every write gets its own sequence number and the order
  is the same in the log, in memory and after a reopen.
- Writes that are waiting at the same moment go into the log together, as one
  write to the file. With the option to force writes to disk, they share one
  forcing, which is what keeps that option usable with many writers.
- A caller is told its write is confirmed only when its own record is in the
  log, as for a single writer.
- Readers do not wait for the writers in line.

## The issues, in order

Each row becomes one GitHub issue. They run in this order, one at a time.

| # | Issue | What it adds | End-to-end test |
| - | ----- | ------------ | --------------- |
| 1 | Delete | `delete(key)`. `get` gives nothing for a deleted key and `scan` skips it. A later put brings the key back. It holds across a flush and a reopen. | Delete keys that are in memory and on disk, reopen, and check `get` and `scan`. |
| 2 | Safe file writes | Bucket files are written under a temporary name and renamed when complete, as the list of buckets already is. `open` removes leftover temporary files. | A store folder with leftover temporary files opens and reads correctly. |
| 3 | Engine: the log | A log file in `pli-engine`: add a record with a checksum, read all complete records back, and stop cleanly at a damaged or half-written end. | None of its own. Covered by issue 4's test. |
| 4 | Recovery on open | The store adds every put and delete to the log before confirming it, cuts the log after a flush, and on `open` puts back what the log holds. | Write, drop the store without closing it, reopen, and find every confirmed write. |
| 5 | The option to force writes to disk | An option on `open`: confirm after the log record reached the disk, or without waiting for that. The documentation says what each survives. | Both settings pass the recovery test; the report shows the cost of the safer one. |
| 6 | One program per store | `open` takes a lock on the folder. A second `open` of the same folder fails with a clear error. The lock is released on `close` and when the program ends. | Open a store twice; the second fails. After closing, it opens. |
| 7 | The command-line program | Program `pli` in its own crate: `put`, `get`, `delete`, `scan`, `stats`, and `check`, which reads every file and reports damage. | Tests run the real program on a temporary folder and read its output. |
| 8 | A real crash | A test that starts the program writing keys, kills it at many different moments, reopens the store each time, and checks that every confirmed write is there and nothing unconfirmed is half there. | This is the test. |
| 9 | One file format on every machine | A small store written once is kept with the tests, and every build must read it. The numbers in the files already have a fixed byte order and size; the log of issue 3 follows the same rule. | Read the kept store and compare with its known content. |
| 10 | CI on Linux, macOS and Windows | The jobs `check` and `e2e` run on all three. | None: this is a change to CI. Hai merges it, and the required checks on `main` are updated. |
| 11 | Read while writing | A store can be shared between threads: several read while one writes. A scan sees the store as it was at one moment. | Threads read and scan while one writes; every answer is one a correct store could give. |
| 12 | Several threads write | `put` and `delete` can be called from several threads at once. The calls are lined up and applied one at a time, and writes that wait together go into the log as one write and share one forcing to disk. | Several threads put their own keys and all update a few shared keys. Afterwards every confirmed write is there, each shared key holds the value with the highest sequence number, and the same is true after the store is dropped without closing and reopened. |
| 13 | Performance, updated | The performance program adds deletes, both settings of issue 5, reads during writes, and puts from 1, 4 and 16 threads to its report. | A small run finishes, and its exact counts match the expected values. |

Rules that apply to every issue come from [`code-layout.md`](code-layout.md).

## How it is run

As in milestone 1: one issue at a time, the factory merges each one once its
checks, the agent review and CI have passed, and the run stops at the first
issue that fails or ends as a draft. Issue 10 changes CI, so the factory stops
there and Hai merges. About an hour and a half in all if nothing fails, going
by milestone 1, where twelve issues took an hour and a quarter.

## When the milestone is done

- All thirteen issues are merged.
- The crash test of issue 8 has passed on all three operating systems.
- The performance table on `main` is written into this page, next to the
  numbers from milestone 1.
- [`milestones.md`](milestones.md) says so.
