# Milestone 2: portable store you can rely on

Part of the [milestones](milestones.md). Drafted by Claude on 2026-12-27 at
Hai's request, and agreed by Hai the same day.

State: done on 2026-12-27. All thirteen issues are built and merged. They are
#38 to #50 on GitHub, grouped under the milestone "Milestone 2: portable store
you can rely on". The text of each issue is the specification; the table
below is the summary. How the run went and what the store measures now are at
the end of this page.

It builds on [milestone 1](milestone-1.md), which was built on 2026-12-27. This
page was checked against that code before the issues were written.

## The goal

After milestone 1 the store works when everything goes well. After this one
it also holds up when things go wrong, and it can be used without writing
Rust:

- A key can be **deleted**.
- A **crash** loses nothing the store had confirmed.
- Two programs cannot damage a store by opening it at the same time.
- There is a **command-line program**, `pli`.
- It runs on **Linux, macOS and Windows**, and a store written on one is
  readable on the others.
- Several threads can **read and write at the same time**. Their writes are
  lined up and applied one at a time.

## Choices

Claude recommended these and Hai agreed to them on 2026-12-27. The fourth is
Hai's own: the first draft had one writing thread.

| Choice | Decision | Why |
| ------ | -------- | --- |
| What "portable" covers | Linux, macOS and Windows, on desktop and server machines. Phones and small devices are not in this milestone. | These three can be tested in CI today, on GitHub's machines. |
| How delete works | A delete is written like a put, as an entry that says "this key is gone". `get` and `scan` skip the key. The space is given back later, when buckets are merged (milestone 6). | It keeps the rule that a bucket file is never changed after it is written. |
| What a crash may lose | Nothing that was confirmed, if the program crashes. If the whole machine loses power, the last moments may be lost, unless the store is opened with the option to force every write to disk, which is slower. | This is the usual default of stores of this kind, and the option is there for those who need more. |
| How many users at once | One program per store folder. Inside it, several threads may read and several may write at the same time. The store lines the writes up and applies them one at a time; they do not run in parallel. | Many callers with one writer underneath is cheap to build and is how LevelDB and RocksDB do it. Writes that really run in parallel are a much bigger job, and are not planned for the portable store. |
| The program's name | `pli`, said as the three letters P, L, I. | Short, and it is the name of the idea, from the PLI and PLI+ papers. The crates already carry it. |

## How crash recovery works

- Every put and delete is first added to the end of a **log file**, with a
  checksum, and only then confirmed.
- A **save point** makes the folder complete without the log: every open
  bucket is written as a bucket file, the new files and the list of buckets
  are forced to disk, and the log is started again, empty. Closing the store
  is a save point, and the store makes one by itself when the log has grown
  past a limit.
- The log cannot be cut when one full bucket is flushed. The store has
  several open buckets, and the entries of the others are then still only in
  memory and in the log. So the list of buckets is written only at a save
  point, and the bucket files written since then are rebuilt from the log
  after a crash.
- On `open`, the bucket files that the list does not name are removed, and
  every record of the log that is newer than the list is applied again. A
  half-written last record is detected by its checksum and dropped; it was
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

Each row is one GitHub issue. They run in this order, one at a time.

| # | GitHub | Issue | What it adds | End-to-end test |
| - | ------ | ----- | ------------ | --------------- |
| 1 | #38 | CI on Linux, macOS and Windows | Four new CI jobs run the checks and the end-to-end tests on macOS and Windows. The jobs `check`, `e2e` and `perf` stay as they are. | None: it changes no behaviour of the store. It changes CI, so Hai merges it. |
| 2 | #39 | Delete a key | `delete(key)`. `get` gives nothing for a deleted key and `scan` skips it. A later put brings the key back. The bucket file gets version 2; version 1 is still read. | Puts, deletes and puts again from a fixed seed, in memory and on disk, compared with a plain map, also after a reopen. |
| 3 | #40 | Safe file writes | Bucket files are written under a temporary name and renamed when complete, as the list of buckets already is. `close` forces the files to disk. `open` removes leftover temporary files. | A store folder with leftover temporary files opens and reads correctly. |
| 4 | #41 | Engine: the log | A log file in `pli-engine`: add records with a checksum, read all complete records back, and stop cleanly at a damaged or half-written end. | Add records, cut the file in the middle of the last one, read all but the last, add more. |
| 5 | #42 | Recovery on open | The store adds every put and delete to the log before confirming it, makes save points, and on `open` puts back what the log holds. | Write, drop the store without closing it, reopen, and find every confirmed write; several rounds, one with the end of the log cut off. |
| 6 | #43 | The option to force writes to disk | An option on `open`: confirm after the log record reached the disk, or without waiting for that. The documentation says what each survives. | The recovery test under both settings, with the count of forcings checked. |
| 7 | #44 | One program per store folder | `open` takes a lock on the folder. A second `open` of the same folder fails at once with a clear error. The lock is released on `close` and when the program ends. | Open a store twice; the second fails. After closing, it opens. |
| 8 | #45 | The command-line program `pli` | A new crate `pli-cli` with the program `pli`: `put`, `get`, `delete`, `scan`, `stats`, and `check`, which reads every file and reports damage. | A whole session on a temporary folder, and `check` on a store with one damaged byte. A second test runs the real program as a process. |
| 9 | #46 | A real crash | A test that starts a program writing keys, kills it at 40 or more different moments, reopens the store each time, and checks that every confirmed write is there and nothing else differs. | This is the test. |
| 10 | #47 | One file format on every machine | Two small stores are kept with the tests, one in today's formats and one in those of milestone 1, and every build on every system must read them. A page lists the files of a store folder and their versions. | Read the kept stores and compare with their known content. |
| 11 | #48 | Share the store between threads: read while writing | `put` and `delete` take `&self`, and a store can be shared between threads. A read sees the store as it was at one moment. | One thread writes while four read and scan; every answer is the store after some number of the writes. |
| 12 | #49 | Several threads write | `put` and `delete` can be called from several threads at once. The calls are lined up and applied one at a time, and writes that wait together go into the log as one write and share one forcing to disk. | Eight threads put their own keys and all update sixteen shared keys. Afterwards every confirmed write is there, each shared key holds the last value some thread wrote, and the same is true after the store is dropped without closing and reopened. |
| 13 | #50 | Performance, updated | The performance program adds deletes, puts from several threads and reads during writes to its report, next to the forcing option of issue 6. | Small runs with each new option finish, and their exact counts match the expected values. |

Rules that apply to every issue come from [`code-layout.md`](code-layout.md).

What changed from the first draft of this table:

- CI on the three systems moved from tenth to first, so that every later
  issue is tested on all three from the start. File renames, locks and killed
  programs are where the systems differ.
- Several threads writing was added as issue 12 (Hai, 2026-12-27).
- The engine's log got an end-to-end test of its own, as every engine piece
  of milestone 1 had.

## How it is run

As in milestone 1: one issue at a time, the factory merges each one once its
checks, the agent review and CI have passed, and the run stops at the first
issue that fails or ends as a draft. Issue 1 changes CI, so the factory does
not merge it and Hai does. About an hour and a half in all if nothing fails,
going by milestone 1, where twelve issues took an hour and a quarter.

Before the first run, this project is set to a fixed release of the mini
factory (Hai, 2026-12-27), so that a later change to the factory does not
reach this project until Hai chooses to move to it.

After issue 1 is merged, the four new CI jobs can be made required on `main`.
That is a change to the settings of the repository, and Hai's to decide.

## How the run went

The mini factory built the thirteen issues one at a time on 2026-12-27, in
thirteen pull requests: #52 to #59, #63, #73, #75, #83 and #84. From the
first run to the last merge it took about eight and a half hours. Most of
that was waiting: for Hai's word on three pull requests, and for GitHub's
macOS machines.

- **The review.** Seven issues were approved at the first review (#39, #42,
  #44, #46, #47, #48, #50). Four were approved at the second, after the
  reviewer asked for changes (#40, #43, #45, #49).
- **Two ended as a draft.** #38 had a line in its "Done when" list that
  could only be checked once the pull request existed, so the reviewer could
  not tick it. The change itself had no fault. #41 kept one finding after
  both reviews: a test that could not fail for what its name claimed. Hai had
  the finding sent back, the factory fixed the test, and a third review
  approved it.
- **One more finding after CI.** On #45 the review of the final commit found
  that an error message could take several lines. Hai had it sent back too.
  Since then a small finding goes back to the factory without asking (Hai,
  2026-12-27).
- **Who merged.** The factory merged twelve issues itself. #38 changes CI, so
  the factory left it, and Hai had it merged.
- **What the three systems found.** One real fault, on Windows only: the
  store's count of bytes on disk took the sizes from the folder's listing,
  which on Windows can be old for a file that is open and being written. CI
  on Linux could not have seen it. The factory fixed it in #45.
- **macOS machines.** GitHub cancelled macOS jobs about ten times because no
  machine was free, each time after 15 minutes of waiting. Every one passed
  when it was started again; none was a real failure. More than once this
  kept a finished pull request from merging for half an hour or longer.
- **Tests.** The whole suite on `main` after #50: 496 tests, all passing, 42
  of them end-to-end tests in 24 files. After milestone 1 it was 220.

Lessons that went into the plans that follow: a "Done when" line must be
something the reviewer can check before the pull request exists; issues are
named by their GitHub number only; and a job that GitHub cancelled is started
again without asking.

## The numbers after milestone 2

One run of `pli-bench` for each load pattern on `main` after #50, in the
factory's container on a Mac, with the settings of milestone 1: 200,000 keys,
buckets of 1,000 entries, 16 open buckets, 1,000 lookups and 100 scans of 100
keys. The counts are exact. The timings are from single runs and are only a
rough guide.

| Load pattern | Bucket files | Files read per lookup | Files read per scan | Puts per second | Lookups per second | Average scan |
| ------------ | ------------ | --------------------- | ------------------- | --------------- | ------------------ | ------------ |
| Sequential | 200 | 1.00 | 1.12 | 734,000 | 8,533 | 0.14 ms |
| Random | 207 | 16.02 | 16.14 | 697,000 | 513 | 2.03 ms |
| Drifting | 200 | 1.00 | 1.14 | 688,000 | 8,099 | 0.15 ms |

Next to [milestone 1](milestone-1.md):

- **The counts did not move.** The same files, and the same files read for a
  lookup and a scan. Reading is as fast as before.
- **Puts are about ten times slower**: about 0.7 million a second, from 6 to
  8 million. That is the price of the log. Every put is now one write to the
  log file before it is confirmed, where milestone 1 only filled a bucket in
  memory. It is what makes a confirmed write survive a crash.

What the new options show, each in one run:

| Run | What it shows |
| --- | ------------- |
| Random keys, then 50,000 of the 200,000 deleted | 898,000 deletes a second. The folder grows, from 6.6 MB to 7.5 MB and from 207 to 256 files, and a lookup reads 19 files, not 16. A deleted key costs space and time until buckets are merged, in milestone 6. |
| Sequential keys from 4 threads | The 200,000 puts went into the log in 142,000 writes: writes that waited together were written together. The rate fell to 365,000 a second, because the threads take turns. The keys of four threads no longer arrive in order, so a lookup reads 4.5 files, not 1. |
| Lookups from 4 threads while one thread writes | 19,900 lookups a second, against 8,500 from one thread with nothing else running. Readers do not wait for the writer. |
| Every put forced to disk, 5,000 puts, 1 thread | 4,400 puts a second, with 5,000 forcings. |
| Every put forced to disk, 5,000 puts, 8 threads | 16,800 puts a second, with 1,210 forcings: about four puts share one. This is why the lined-up writes are grouped. |

The last two rows are from a container on a Mac, where a forcing may not
reach the real disk. On a real disk both will be slower, and the gap between
them wider.

What the numbers say for later milestones:

- The cost of a put is now the cost of the log. A program that loads much
  data at once would gain from a way to put many keys with one write to the
  log. That is not planned yet; the comparison of milestone 3 will show how
  much it matters.
- Random keys still cost 16 files for a lookup, as after milestone 1. That
  waits for the tuning of milestone 6.

## When the milestone is done

- All thirteen issues are merged.
- The crash test of issue 9 has passed on all three operating systems.
- The performance table on `main` is written into this page, next to the
  numbers from milestone 1.
- [`milestones.md`](milestones.md) says so.
