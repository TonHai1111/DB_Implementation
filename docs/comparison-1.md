# The first comparison: the key-value store against redb and RocksDB

Part of [milestone 3](milestone-3.md), for issue #72. Written by Claude on
2026-12-28 from two runs of the comparison workflow that were made that day.
Every number on this page comes from those two runs, which are linked below,
except in the section on [range queries](#range-queries-what-the-papers-test-and-a-side-trial),
which has a side trial of its own and says so. The full tables, as the runs
produced them, are at the end.

This is a first look. This store is not tuned, the other stores run with
their defaults, and each size was run once. The page shows where the store
stands and what to work on. It does not say which store is best.

## In short

- **Lookups are where this store is far behind.** With 10 million random
  keys, a lookup takes 6.1 ms at the median. redb takes 2.8 µs and RocksDB
  13.5 µs. In lookups a second that is 158, against 344,068 and 70,197.
- **A lookup is slow even when the keys arrive in order**: 0.3 ms at
  10 million keys, against about 3 µs for the other two, so about 100 times
  slower.
- **Scans are behind as well, less so the longer they are.** A scan of 100
  keys is 13 to 372 times slower than the other two. A scan of 10,000 keys
  is 2.3 to 7.8 times slower.
- **The papers are about range queries, and these runs did not test
  them.** The papers measure queries that return 0.3% to 57% of the rows.
  The widest scan here returns 1% at most. A side trial with scans of 1%,
  10% and 30% of the keys found this store about 3 times slower than
  RocksDB at every width. See
  [range queries](#range-queries-what-the-papers-test-and-a-side-trial).
- **Loading is the strong side.** "Loading" is putting all the keys into
  an empty store, and its speed is the column "puts/s". This store loads
  3 to 8 times faster than redb. On random keys it loads as fast as RocksDB. On sequential and
  drifting keys RocksDB loads faster: this store reaches 0.69 to 0.86 of
  its speed.
- **Bytes written: 2.32 for each byte stored, at every size and in every
  pattern.** At 1 million keys that is the most of the three stores. At
  10 million random keys RocksDB writes 3.90 and redb 16.50, and this store
  writes the least.
- **Space on disk** is about 10% above RocksDB. At 10 million random or
  drifting keys it is about half of redb.

## What was run

The workflow `Compare` was started by hand twice on `main`, at commit
`0b5d942`, once for each size. How to start it is in the
[README](../README.md#the-comparison-on-github).

| | 1 million keys | 10 million keys |
| --- | --- | --- |
| Run | [52428339145](https://github.com/TonHai1111/DB_Implementation/actions/runs/52428339145) | [52428355394](https://github.com/TonHai1111/DB_Implementation/actions/runs/52428355394) |
| Started | 2026-12-29 01:58 UTC | 2026-12-29 02:10 UTC |
| Machine | GitHub runner, Linux 7.0.0-1024-azure, 4 processors, 15.6 GiB of memory | GitHub runner, Linux 7.0.0-1021-aws, 4 processors, 15.3 GiB of memory |
| Processor | AMD EPYC 9V74 | Intel Xeon 6975P-C |
| Compiler | rustc 1.101.0 | rustc 1.101.0 |
| Inputs | `keys=1000000`, `open_buckets=1024` | `keys=10000000`, `open_buckets=1024` |

The times are in UTC, as the tables give them. By the local date that the
other pages of this project use, both runs were on 2026-12-28.

**GitHub gave the two runs two different machines.** Inside one run every
store ran on the same machine, one after the other, so the stores of one
table can be compared. The speeds of the 1 million table and of the
10 million table cannot be set side by side: this store put 290,694 keys a
second on the first machine and 627,171 on the second, with the same
program. The bytes written and the bytes on disk do not depend on the
machine, and can be compared across the two sizes.

Each run did this three times, once for each load pattern (sequential,
random and drifting keys, as in [milestone 1](milestone-1.md)), with the
seed 1:

1. Every store is checked against a plain map, before anything is timed.
   All four stores passed in all six tables.
2. The store is opened in an empty folder and loaded with the keys, each
   with a value of 100 bytes, and closed.
3. It is opened again for 100,000 lookups, half of them for keys that are
   not there, then 1,000 scans of 100 keys and 1,000 scans of 10,000 keys.

Each store runs in a process of its own.

## The settings of every store

These are the settings lines of the tables, in short. The full lines are in
the tables at the end.

| Store | Settings |
| --- | --- |
| `pli`, this store | Bucket capacity 1,000, at most 1,024 open buckets, a save point at 64 MiB of log, writes not forced to disk. |
| `redb` | redb 5.0.1. One table from a `u64` key to bytes. Each put is its own write transaction, committed without forcing it to disk (`Durability::None`). |
| `rocksdb` | RocksDB 11.8.1 through the crate `rocksdb` 0.25.0. Its default options, with compression off because this store does not compress. Its log is on, and no write is forced to disk. |
| `memory` | A `BTreeMap` of the Rust standard library. Nothing is written to disk. It is not a store. Its row shows what the work costs with no store at all. |

Two things to keep in mind when reading the numbers:

- **redb gives a weaker promise.** With this store and with RocksDB, a
  write survives the program ending. With redb in these settings, the puts
  since the last forced commit are lost if the program ends without a
  close. redb has no setting with the same promise as the other two. So
  redb's load speed is for less safety, and it is still the slowest of the
  three.
- **1,024 open buckets is a choice for this first look.** The plan says the
  number is set for the size of the run and printed. The store's default is
  16. A trial on another machine before these runs showed that more than
  about 1,024 no longer helped the lookups; its numbers are not on this
  page. The same number was used for both sizes.

## The numbers

Short tables, made from the full ones: the main columns, with the times
rounded. `µs` is a millionth of a second, so 1,000 µs is 1 ms. "99 in 100"
is the time that 99 lookups in 100 are at or below. `memory`, the plain
map, is the last row of each table.

### 1 million keys

**Sequential keys.** The four stores took 43 s in all.

| Store | Puts a second | Lookups a second | Found: median | Found: 99 in 100 | Not found: median | Scan of 100: median | Scan of 10,000: median | On disk | Written per stored byte | Most memory |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| `pli` | 290,694 | 6,186 | 319 µs | 343 µs | 0.74 µs | 325 µs | 4,556 µs | 125.1 MB | 2.32 | 47 MiB |
| `redb` | 97,888 | 721,121 | 1.50 µs | 4.32 µs | 0.68 µs | 11.3 µs | 918 µs | 142.6 MB | 1.07 | 174 MiB |
| `rocksdb` | 393,541 | 405,054 | 3.78 µs | 5.95 µs | 1.31 µs | 22.8 µs | 1,949 µs | 113.8 MB | 1.74 | 108 MiB |
| `memory` | 5,285,052 | 2,812,524 | 0.55 µs | 1.09 µs | 0.03 µs | 4.44 µs | 339 µs | none | 0.00 | 194 MiB |

**Random keys.** The four stores took 365 s in all.

| Store | Puts a second | Lookups a second | Found: median | Found: 99 in 100 | Not found: median | Scan of 100: median | Scan of 10,000: median | On disk | Written per stored byte | Most memory |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| `pli` | 288,764 | 308 | 3,243 µs | 3,440 µs | 3,243 µs | 3,270 µs | 8,100 µs | 125.1 MB | 2.32 | 71 MiB |
| `redb` | 83,885 | 528,507 | 1.44 µs | 3.99 µs | 1.28 µs | 12.2 µs | 1,032 µs | 165.6 MB | 1.53 | 225 MiB |
| `rocksdb` | 273,280 | 189,007 | 3.95 µs | 9.34 µs | 6.60 µs | 26.2 µs | 2,127 µs | 115.7 MB | 1.75 | 107 MiB |
| `memory` | 2,267,292 | 2,140,660 | 0.52 µs | 0.83 µs | 0.29 µs | 10.5 µs | 1,005 µs | none | 0.00 | 181 MiB |

**Drifting keys.** The four stores took 62 s in all.

| Store | Puts a second | Lookups a second | Found: median | Found: 99 in 100 | Not found: median | Scan of 100: median | Scan of 10,000: median | On disk | Written per stored byte | Most memory |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| `pli` | 282,323 | 3,076 | 320 µs | 416 µs | 320 µs | 329 µs | 4,711 µs | 125.1 MB | 2.32 | 47 MiB |
| `redb` | 89,885 | 498,458 | 1.51 µs | 4.45 µs | 1.33 µs | 13.2 µs | 1,088 µs | 285.2 MB | 1.96 | 271 MiB |
| `rocksdb` | 352,536 | 268,421 | 3.84 µs | 6.16 µs | 4.00 µs | 23.3 µs | 1,976 µs | 114.1 MB | 1.74 | 106 MiB |
| `memory` | 5,058,405 | 1,836,901 | 0.58 µs | 1.06 µs | 0.36 µs | 5.22 µs | 424 µs | none | 0.00 | 193 MiB |

### 10 million keys

**Sequential keys.** The four stores took 172 s in all.

| Store | Puts a second | Lookups a second | Found: median | Found: 99 in 100 | Not found: median | Scan of 100: median | Scan of 10,000: median | On disk | Written per stored byte | Most memory |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| `pli` | 627,171 | 6,467 | 306 µs | 329 µs | 0.62 µs | 312 µs | 4,620 µs | 1,250.5 MB | 2.32 | 310 MiB |
| `redb` | 87,340 | 525,312 | 2.88 µs | 4.95 µs | 0.68 µs | 14.9 µs | 1,189 µs | 1,155.8 MB | 1.07 | 1,002 MiB |
| `rocksdb` | 906,991 | 493,839 | 3.35 µs | 6.24 µs | 0.27 µs | 23.4 µs | 1,959 µs | 1,137.5 MB | 2.22 | 311 MiB |
| `memory` | 6,559,913 | 1,541,559 | 1.13 µs | 1.80 µs | 0.04 µs | 4.69 µs | 694 µs | none | 0.00 | 1,793 MiB |

**Random keys.** The four stores took 864 s in all.

| Store | Puts a second | Lookups a second | Found: median | Found: 99 in 100 | Not found: median | Scan of 100: median | Scan of 10,000: median | On disk | Written per stored byte | Most memory |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| `pli` | 521,062 | 158 | 6,076 µs | 8,051 µs | 6,073 µs | 6,132 µs | 10,891 µs | 1,250.9 MB | 2.32 | 310 MiB |
| `redb` | 66,653 | 344,068 | 2.80 µs | 4.64 µs | 2.78 µs | 16.5 µs | 1,435 µs | 2,281.7 MB | 16.50 | 1,159 MiB |
| `rocksdb` | 459,427 | 70,197 | 13.5 µs | 35.4 µs | 15.1 µs | 37.5 µs | 2,063 µs | 1,154.0 MB | 3.90 | 311 MiB |
| `memory` | 1,280,920 | 1,189,358 | 0.88 µs | 1.32 µs | 0.65 µs | 10.8 µs | 1,271 µs | none | 0.00 | 1,663 MiB |

**Drifting keys.** The four stores took 198 s in all.

| Store | Puts a second | Lookups a second | Found: median | Found: 99 in 100 | Not found: median | Scan of 100: median | Scan of 10,000: median | On disk | Written per stored byte | Most memory |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| `pli` | 627,293 | 3,229 | 305 µs | 330 µs | 305 µs | 315 µs | 4,671 µs | 1,250.5 MB | 2.32 | 310 MiB |
| `redb` | 84,637 | 321,798 | 2.96 µs | 5.12 µs | 2.93 µs | 17.8 µs | 1,639 µs | 2,281.7 MB | 1.97 | 1,156 MiB |
| `rocksdb` | 732,511 | 279,873 | 3.28 µs | 6.80 µs | 3.23 µs | 24.6 µs | 1,845 µs | 1,140.7 MB | 3.19 | 311 MiB |
| `memory` | 6,074,124 | 1,074,718 | 0.95 µs | 1.61 µs | 0.72 µs | 4.33 µs | 684 µs | none | 0.00 | 1,780 MiB |

## Where this store is behind, worst first

"Times slower" is this store's time divided by the other store's time.
The first figure is for 10 million keys, the one in brackets for 1 million.

| # | What | This store | redb | RocksDB | Times slower than redb | Times slower than RocksDB |
| - | --- | ---: | ---: | ---: | ---: | ---: |
| 1 | A lookup on random keys, median | 6,076 µs | 2.80 µs | 13.5 µs | 2,172 (2,249) | 450 (822) |
| 2 | A scan of 100 keys on random keys, median | 6,132 µs | 16.5 µs | 37.5 µs | 372 (269) | 164 (125) |
| 3 | A lookup on sequential keys, median | 306 µs | 2.88 µs | 3.35 µs | 106 (213) | 91 (85) |
| 4 | A scan of 100 keys on sequential keys, median | 312 µs | 14.9 µs | 23.4 µs | 21 (29) | 13 (14) |
| 5 | A scan of 10,000 keys on random keys, median | 10,891 µs | 1,435 µs | 2,063 µs | 7.6 (7.8) | 5.3 (3.8) |
| 6 | A scan of 10,000 keys on sequential keys, median | 4,620 µs | 1,189 µs | 1,959 µs | 3.9 (5.0) | 2.4 (2.3) |

The columns of times are those of 10 million keys. Drifting keys are close
to sequential keys in every row, so they are left out of this table.

Three more, where the gap is small or only against one store:

| # | What | This store | redb | RocksDB |
| - | --- | ---: | ---: | ---: |
| 7 | Puts a second on sequential keys, 10 million | 627,171 | 87,340 | 906,991 |
| 8 | Bytes written for each byte stored, sequential keys, 10 million | 2.32 | 1.07 | 2.22 |
| 9 | Space on disk, sequential keys, 10 million | 1,250.5 MB | 1,155.8 MB | 1,137.5 MB |

What stands behind each:

1. **Lookups on random keys.** A lookup reads every bucket file whose range
   holds the key, and reads each of them whole. On random keys many ranges
   overlap. In the same table a lookup on random keys takes 10 times as
   long as a lookup on sequential keys at 1 million keys, and 20 times as
   long at 10 million. So it grows with the store, even with 1,024 open
   buckets. This is the largest gap on the page: 158 lookups a second.
2. **Short scans on random keys.** The same cause. A scan of 100 keys costs
   as much as one lookup, because both read the same whole files.
3. **Lookups on sequential keys.** Here a key is in one bucket file only,
   and a lookup still takes 0.3 ms. That is the price of reading one bucket
   file of 1,000 entries whole to find one key, every time. The other
   stores read one small block and keep it in memory.
4. **Short scans on sequential keys.** The same 0.3 ms: one bucket file.
5. **Long scans on random keys.** The gap is much smaller than for short
   scans, because a long scan needs more of what it reads.
6. **Long scans on sequential keys.** The smallest gap of the six. Over
   all patterns and both sizes a scan of 10,000 keys is 2.3 to 7.8 times
   slower.
7. **Load speed against RocksDB** on sequential and drifting keys: 0.69
   and 0.86 of its speed at 10 million keys, 0.74 and 0.80 at 1 million.
   On random keys the two are level: 1.13 and 1.06.
8. **Bytes written on sequential keys.** See [what the plan
   expected](#what-the-plan-expected-and-what-the-runs-show).
9. **Space on disk** is 8% to 10% above RocksDB in every table. A key with
   its value is 108 bytes, and takes 125 bytes on disk in this store.

## Where this store is ahead or level

- **Load speed against redb**: 7.2 to 7.8 times faster at 10 million keys,
  3.0 to 3.4 times at 1 million, and with a stronger promise for each
  write.
- **Load speed on random keys against RocksDB**: 521,062 against 459,427
  puts a second at 10 million keys, 288,764 against 273,280 at 1 million.
  With one run for each size, that is level, not ahead.
- **Bytes written at 10 million random keys**: 2.32, against 3.90 for
  RocksDB and 16.50 for redb. On drifting keys: 2.32, against 3.19 for
  RocksDB and 1.97 for redb.
- **Space on disk against redb** at 10 million random or drifting keys:
  1,250 MB against 2,282 MB.
- **Memory at 1 million keys**: 47 to 71 MiB, against 106 to 108 MiB for
  RocksDB and 174 to 271 MiB for redb. At 10 million keys the figure does
  not tell this store from RocksDB; see [what the comparison could not
  show](#what-the-comparison-could-not-show).

## What the plan expected, and what the runs show

The [plan](milestone-3.md#what-to-expect-from-the-numbers) named three
things to expect.

**"It should load fast and write few bytes for each byte stored."** Half
confirmed.

- It loads fast: faster than redb everywhere, level with RocksDB on random
  keys, behind RocksDB on keys that arrive in order.
- It does not write few bytes at a small size. It writes 2.32 bytes for
  each byte stored, in all six tables. The figure fits two writes for each
  put: one to the log, which milestone 2 added so that a crash loses
  nothing, and one to a bucket file. A key with its value takes 125 bytes
  on disk, and twice 125 over 108 is about 2.3. This is Claude's reading of the
  figure; the runs do not split the bytes by file.
- What the papers claim does show, at the larger size. This store's figure
  does not grow, because a bucket file is written once and never merged.
  RocksDB's grows with the store, as it merges: on random keys from 1.75 at
  1 million keys to 3.90 at 10 million, on drifting keys from 1.74 to 3.19,
  on sequential keys from 1.74 to 2.22. On random keys redb's grows from
  1.53 to 16.50.

**"Lookups on random keys are where the store is weak."** Confirmed, and
it is worse than the plan's wording suggests: 450 to 2,249 times slower
than the other two.

**"Nothing is cached."** Confirmed by the lookups on sequential keys, where
no ranges overlap and a lookup is still about 100 times slower.

## Range queries: what the papers test, and a side trial

Hai said on 2026-12-28, after reading the numbers above, that the design is
meant for range queries and searches for near values, not for the lookup of
one key. This section checks that against the papers and the numbers.

### What the papers test

Every experiment with queries in the four papers is a range query: all rows
whose indexed value lies between two values. Claude found no experiment
with lookups of one key in them.

| Paper | Share of the rows a query returns |
| --- | --- |
| PLI (SSDBM 2017) | 10%, 20% and 30% |
| PLI+ (DAPD 2018) | 1% to 57% |
| Min-Max (SSDBM 2021) | 0.3% to 5% |
| LDI (IEEE BigData 2021) | 0.3% to 15% |

The widest scan of the two runs above returns 10,000 keys. That is 1% of
1 million keys and 0.1% of 10 million. So these runs are at the lower edge
of the papers' range or below it, and most of what they measure, the
lookups and the scans of 100 keys, is outside it.

### What the two runs already show

The gap gets smaller as a query returns more. Times slower than RocksDB at
the median, at 10 million keys:

| Pattern | One key | Scan of 100 keys | Scan of 10,000 keys |
| --- | ---: | ---: | ---: |
| Random | 450 | 164 | 5.3 |
| Sequential | 91 | 13 | 2.4 |
| Drifting | 93 | 13 | 2.5 |

The lookup of one key is the worst case of this design: it reads a whole
bucket file of 1,000 keys and returns one of them. A wide scan uses nearly
everything it reads.

### A side trial with wider scans

To see whether the gap closes on wider scans, Claude ran `pli-compare` once
more on 2026-12-28, with scans of 10,000, 100,000 and 300,000 keys on
1 million keys. That is 1%, 10% and 30% of the keys.

This trial is not one of the two runs above, and its speeds cannot be
compared with theirs:

- It ran in a Docker container on a Mac, not on GitHub: Linux
  6.8.0-100-generic on an ARM processor, 4 processors, 7.7 GiB of memory.
- It ran once, with 50 scans of each width and 1,000 lookups.
- The code is the same commit, `0b5d942`, and the settings of the stores
  are the same, with at most 1,024 open buckets.

All three stores agreed with the plain map. The time of one scan at the
median, in milliseconds:

| Pattern | Scan of | This store | redb | RocksDB | Times slower than redb | Times slower than RocksDB |
| --- | --- | ---: | ---: | ---: | ---: | ---: |
| Sequential | 1% | 5.3 | 0.86 | 1.8 | 6.2 | 3.0 |
| Sequential | 10% | 54.0 | 5.4 | 18.4 | 10.0 | 2.9 |
| Sequential | 30% | 172.3 | 15.0 | 56.4 | 11.5 | 3.1 |
| Random | 1% | 9.3 | 1.1 | 1.9 | 8.7 | 5.0 |
| Random | 10% | 60.3 | 5.8 | 20.2 | 10.5 | 3.0 |
| Random | 30% | 178.5 | 16.1 | 60.5 | 11.1 | 2.9 |
| Drifting | 1% | 5.5 | 1.3 | 1.8 | 4.3 | 3.1 |
| Drifting | 10% | 53.8 | 6.8 | 18.5 | 7.9 | 2.9 |
| Drifting | 30% | 174.4 | 17.1 | 56.0 | 10.2 | 3.1 |

What the trial shows:

- **The gap does not close.** From 10% up this store is 2.9 to 3.1 times
  slower than RocksDB in every pattern, and 7.9 to 11.5 times slower than
  redb.
  For each key a scan returns, this store spends 0.53 to 0.60 µs (0.93 on
  random keys at 1%), RocksDB 0.18 to 0.20 µs, and redb 0.05 to 0.13 µs.
  This store's and RocksDB's cost for each key stays the same as the scan
  gets wider; redb's falls.
- **The order in which the keys arrived stops mattering.** At 10% and 30%
  a scan on random keys costs this store as much as on sequential keys,
  within 12%. At 1% it costs 1.8 times as much, and for one key about
  10 times as much. This is what the papers claim for approximately
  sorted buckets: a wide range reads few buckets it does not need.

Why it is still behind is Claude's reading; the trial does not show where
the time goes.

- **Reading a bucket file is slow.** In the trial a lookup on sequential
  keys, which reads one bucket file of 1,000 keys, took 377 µs at the
  median. A scan pays about that for every 1,000 keys it returns, which
  is 0.38 µs of the 0.53 to 0.60 µs for each key. This is a cost of the
  code as it is, and work for the tuning of milestone 6.
- **The setting hides what the design saves.** Everything fits in memory,
  so no store waits for a disk. The papers measured tables larger than
  memory on real disks, against an index that is not clustered and against
  an LSM tree that still merges.

So the direction holds: this store is nearest to the others on wide range
queries, and farthest on one key. But on this machine it is not ahead on
any query yet.

## What the comparison could not show

- **The queries the papers are about.** The two runs have no scan wider
  than 1% of the keys. The side trial above has, but it is one run on
  another machine. See
  [range queries](#range-queries-what-the-papers-test-and-a-side-trial).
- **One run for each size.** Nothing was repeated, so a small difference
  between two stores may be chance. The gaps in the table above are far
  larger than that.
- **Two machines.** See [what was run](#what-was-run).
- **Everything fits in memory.** The largest store is 2.3 GB on a machine
  with 15 GiB, and the lookups come right after the load. So no lookup
  waits for the disk: these are times of the processor and of copying
  bytes. With a store larger than memory, or right after a restart, the
  picture can change in either direction.
- **The memory figure at 10 million keys.** "Most memory" is of the whole
  process, with the program and the list of keys of the workload in it.
  At 10 million keys this store and RocksDB are within 2 MiB of each other
  in all three patterns, at 310 and 311 MiB. That suggests the figure shows
  the workload and not the store. It still shows that redb used about
  1,000 to 1,160 MiB.
- **Keys that are not there, on sequential keys.** The sequential keys
  start at a random number and count up. Nearly every missing key of the
  workload lies below the first key, outside every bucket's range, so every
  store answers it in under 2 µs at the median. That column says little
  for this pattern.
- **Files read for each lookup** are not in the table of `pli-compare`.
  `pli-bench` has that column.
- **redb's weaker promise**, and RocksDB with its defaults only, as said
  under the settings.

Left for the second part, [milestone 5](milestones.md), as the plan
listed: the columnar database, more stores (LevelDB, LMDB, sled), RocksDB
with tuned settings, writes forced to disk, deletes, several threads, and
lookups right after a restart.

## What this points to

This is Claude's reading, for the tuning of milestone 6. Nothing here is
decided.

1. **Do not read a whole bucket file to find one key.** Rows 3 and 4 are
   this cost alone, and it is inside rows 1 and 2 as well.
2. **Keep bucket files that were just read in memory.** Both other stores
   do.
3. **Read fewer files for a key on random keys**, which is what the
   reorganizing of the papers is for. More open buckets only stand in for
   it, and they stop helping.
4. **Look at the second write.** The log doubles the bytes written. At a
   small size that puts this store behind both others.
5. **Make the comparison measure better** before the second part: the
   memory of the store alone, missing keys that fall between the keys,
   the files read for each lookup, both sizes on one machine, and more
   than one run.
6. **Test the queries the design is for.** Scans of 1%, 10% and 30% of
   the keys belong in the workload of the second part, next to the
   lookups. Hai also asked on 2026-12-28 for searches for the nearest
   values (k-NN), on one index and over several columns. They are in the
   sketches of [milestones 4 and 5](milestones.md).
7. **Make reading a bucket file faster.** It is the whole cost of a wide
   scan, where items 1 to 3 do not help: a wide scan needs every key of
   the files it reads. Measured after this report was merged: about nine
   tenths of that time is the checksum. See
   [the tuning milestone](milestones.md#what-the-first-comparison-asks-of-the-tuning).

## The tables as the runs produced them

Each of the first two blocks is the file `compare-tables.txt` of the run,
unchanged. It is also under Artifacts on the page of the run, as
`compare-tables`. The third block is the output of the side trial. The
tables are wide; scroll to the right.

### 1 million keys

```text
commit: 0b5d9426ff71884026c202954b9bf40c9f465191
date: 2026-12-29T01:58:01Z
run: https://github.com/TonHai1111/DB_Implementation/actions/runs/52428339145
machine: GitHub runner ubuntu26 20261214.36.1, Linux 7.0.0-1024-azure, 4 processors, 15.6 GiB of memory
processor: AMD EPYC 9V74 80-Core Processor
compiler: rustc 1.101.0 (4fe83d837 2026-12-22)

pattern: sequential (the whole run took 43 s)

workload: pattern sequential, keys 1000000, seed 1, value size 100, lookups 100000, scans 1000 of each width, scan widths 100,10000
settings of pli: bucket capacity 1000, open buckets 1024, a save point at 67108864 bytes of log, writes not forced to disk
settings of memory: a BTreeMap of the standard library, in memory; nothing is written to disk
settings of redb: redb 5.0.1, one table from a u64 key to bytes in the file store.redb, each put its own write transaction, committed with Durability::None, which does not force it to disk; close makes everything durable; the puts since the last durable commit are lost if the program ends without close, which is weaker than pli
settings of rocksdb: RocksDB 11.8.1 through the crate rocksdb 0.25.0, the default options of RocksDB with two changes: the database is created when it is missing, and compression is off, because pli does not compress; a key is stored as its 8 bytes with the highest byte first, so the order of the keys is the order of the numbers; the log of RocksDB is on, and no write is forced to disk; a scan is an iterator from the low key to the high key, both included

store     puts/s  lookups/s  found median (us)  found 99 in 100 (us)  found longest (us)  not found median (us)  not found 99 in 100 (us)  not found longest (us)  scan 100 (us)  scan 100 median (us)  scan 100 99 in 100 (us)  scan 100 longest (us)  scan 10000 (us)  scan 10000 median (us)  scan 10000 99 in 100 (us)  scan 10000 longest (us)  bytes on disk  written per stored byte  most memory (KiB)  keys put  lookups found  lookups not found  scan 100 entries  scan 10000 entries  found times  not found times  scan 100 times  scan 10000 times
-------  -------  ---------  -----------------  --------------------  ------------------  ---------------------  ------------------------  ----------------------  -------------  --------------------  -----------------------  ---------------------  ---------------  ----------------------  -------------------------  -----------------------  -------------  -----------------------  -----------------  --------  -------------  -----------------  ----------------  ------------------  -----------  ---------------  --------------  ----------------
pli       290694       6186            319.491               342.896            1271.185                  0.741                     1.242                  99.477          358.5               324.959                  654.285                717.429           4694.5                4555.800                   4732.211                 5890.128      125064108                     2.32              47872   1000000          50000              50000            100000            10000000        50000            50000            1000              1000
memory   5285052    2812524              0.551                 1.092              17.696                  0.030                     0.040                   7.622            5.5                 4.437                    6.590                 20.920            439.1                 339.350                    395.033                  508.891              0                     0.00             198688   1000000          50000              50000            100000            10000000        50000            50000            1000              1000
redb       97888     721121              1.502                 4.316              30.294                  0.681                     0.851                  19.439           12.8                11.286                   19.629                 28.181           1038.1                 918.275                   1011.952                 1142.555      142610432                     1.07             177848   1000000          50000              50000            100000            10000000        50000            50000            1000              1000
rocksdb   393541     405054              3.776                 5.948             309.156                  1.312                     1.642                 240.896           23.8                22.823                   31.736                 64.065           2086.2                1948.714                   2632.553                 4052.678      113811874                     1.74             110436   1000000          50000              50000            100000            10000000        50000            50000            1000              1000

timings, which change from run to run: puts/s, lookups/s, found median (us), found 99 in 100 (us), found longest (us), not found median (us), not found 99 in 100 (us), not found longest (us), scan 100 (us), scan 100 median (us), scan 100 99 in 100 (us), scan 100 longest (us), scan 10000 (us), scan 10000 median (us), scan 10000 99 in 100 (us), scan 10000 longest (us)
measured from the system: bytes on disk, written per stored byte, most memory (KiB)
exact counts, the same in every run: keys put, lookups found, lookups not found, scan 100 entries, scan 10000 entries, found times, not found times, scan 100 times, scan 10000 times

pattern: random (the whole run took 365 s)

workload: pattern random, keys 1000000, seed 1, value size 100, lookups 100000, scans 1000 of each width, scan widths 100,10000
settings of pli: bucket capacity 1000, open buckets 1024, a save point at 67108864 bytes of log, writes not forced to disk
settings of memory: a BTreeMap of the standard library, in memory; nothing is written to disk
settings of redb: redb 5.0.1, one table from a u64 key to bytes in the file store.redb, each put its own write transaction, committed with Durability::None, which does not force it to disk; close makes everything durable; the puts since the last durable commit are lost if the program ends without close, which is weaker than pli
settings of rocksdb: RocksDB 11.8.1 through the crate rocksdb 0.25.0, the default options of RocksDB with two changes: the database is created when it is missing, and compression is off, because pli does not compress; a key is stored as its 8 bytes with the highest byte first, so the order of the keys is the order of the numbers; the log of RocksDB is on, and no write is forced to disk; a scan is an iterator from the low key to the high key, both included

store     puts/s  lookups/s  found median (us)  found 99 in 100 (us)  found longest (us)  not found median (us)  not found 99 in 100 (us)  not found longest (us)  scan 100 (us)  scan 100 median (us)  scan 100 99 in 100 (us)  scan 100 longest (us)  scan 10000 (us)  scan 10000 median (us)  scan 10000 99 in 100 (us)  scan 10000 longest (us)  bytes on disk  written per stored byte  most memory (KiB)  keys put  lookups found  lookups not found  scan 100 entries  scan 10000 entries  found times  not found times  scan 100 times  scan 10000 times
-------  -------  ---------  -----------------  --------------------  ------------------  ---------------------  ------------------------  ----------------------  -------------  --------------------  -----------------------  ---------------------  ---------------  ----------------------  -------------------------  -----------------------  -------------  -----------------------  -----------------  --------  -------------  -----------------  ----------------  ------------------  -----------  ---------------  --------------  ----------------
pli       288764        308           3243.094              3440.223            6493.591               3242.793                  3434.922                5906.421         3299.8              3269.903                 4059.858               4966.344           8423.8                8100.357                   9698.414                11809.148      125086860                     2.32              72688   1000000          50000              50000            100000            10000000        50000            50000            1000              1000
memory   2267292    2140660              0.521                 0.831              19.609                  0.291                     0.551                  10.886           11.5                10.515                   19.368                 21.261           1085.2                1004.712                   1054.625                 1084.019              0                     0.00             185556   1000000          50000              50000            100000            10000000        50000            50000            1000              1000
redb       83885     528507              1.442                 3.986              19.839                  1.282                     4.046                  41.271           13.8                12.168                   20.490                 33.259           1149.5                1032.151                   1117.597                 1234.260      165564416                     1.53             230660   1000000          50000              50000            100000            10000000        50000            50000            1000              1000
rocksdb   273280     189007              3.946                 9.344             312.620                  6.600                    10.265                 133.156           27.6                26.158                   36.814                 63.524           2243.8                2127.480                   2263.008                 2747.633      115732984                     1.75             109932   1000000          50000              50000            100000            10000000        50000            50000            1000              1000

timings, which change from run to run: puts/s, lookups/s, found median (us), found 99 in 100 (us), found longest (us), not found median (us), not found 99 in 100 (us), not found longest (us), scan 100 (us), scan 100 median (us), scan 100 99 in 100 (us), scan 100 longest (us), scan 10000 (us), scan 10000 median (us), scan 10000 99 in 100 (us), scan 10000 longest (us)
measured from the system: bytes on disk, written per stored byte, most memory (KiB)
exact counts, the same in every run: keys put, lookups found, lookups not found, scan 100 entries, scan 10000 entries, found times, not found times, scan 100 times, scan 10000 times

pattern: drifting (the whole run took 62 s)

workload: pattern drifting, keys 1000000, seed 1, value size 100, lookups 100000, scans 1000 of each width, scan widths 100,10000
settings of pli: bucket capacity 1000, open buckets 1024, a save point at 67108864 bytes of log, writes not forced to disk
settings of memory: a BTreeMap of the standard library, in memory; nothing is written to disk
settings of redb: redb 5.0.1, one table from a u64 key to bytes in the file store.redb, each put its own write transaction, committed with Durability::None, which does not force it to disk; close makes everything durable; the puts since the last durable commit are lost if the program ends without close, which is weaker than pli
settings of rocksdb: RocksDB 11.8.1 through the crate rocksdb 0.25.0, the default options of RocksDB with two changes: the database is created when it is missing, and compression is off, because pli does not compress; a key is stored as its 8 bytes with the highest byte first, so the order of the keys is the order of the numbers; the log of RocksDB is on, and no write is forced to disk; a scan is an iterator from the low key to the high key, both included

store     puts/s  lookups/s  found median (us)  found 99 in 100 (us)  found longest (us)  not found median (us)  not found 99 in 100 (us)  not found longest (us)  scan 100 (us)  scan 100 median (us)  scan 100 99 in 100 (us)  scan 100 longest (us)  scan 10000 (us)  scan 10000 median (us)  scan 10000 99 in 100 (us)  scan 10000 longest (us)  bytes on disk  written per stored byte  most memory (KiB)  keys put  lookups found  lookups not found  scan 100 entries  scan 10000 entries  found times  not found times  scan 100 times  scan 10000 times
-------  -------  ---------  -----------------  --------------------  ------------------  ---------------------  ------------------------  ----------------------  -------------  --------------------  -----------------------  ---------------------  ---------------  ----------------------  -------------------------  -----------------------  -------------  -----------------------  -----------------  --------  -------------  -----------------  ----------------  ------------------  -----------  ---------------  --------------  ----------------
pli       282323       3076            319.992               415.923             727.152                319.641                   361.073                 863.073          368.6               328.986                  658.782                684.220           4936.5                4710.767                   5026.252                 5069.723      125064108                     2.32              47808   1000000          50000              50000            100000            10000000        50000            50000            1000              1000
memory   5058405    1836901              0.581                 1.062              11.557                  0.361                     0.791                  15.373            6.3                 5.218                    7.751                 15.242            513.3                 424.306                    474.540                  648.116              0                     0.00             197456   1000000          50000              50000            100000            10000000        50000            50000            1000              1000
redb       89885     498458              1.512                 4.447              23.855                  1.332                     4.406                  19.619           14.4                13.180                   22.233                 32.478           1203.3                1088.415                   1205.527                 1268.030      285216768                     1.96             277384   1000000          50000              50000            100000            10000000        50000            50000            1000              1000
rocksdb   352536     268421              3.836                 6.159             315.265                  3.996                     6.589                  45.217           24.5                23.274                   35.653                 80.669           2110.7                1975.613                   2243.108                 3488.214      114135872                     1.74             108924   1000000          50000              50000            100000            10000000        50000            50000            1000              1000

timings, which change from run to run: puts/s, lookups/s, found median (us), found 99 in 100 (us), found longest (us), not found median (us), not found 99 in 100 (us), not found longest (us), scan 100 (us), scan 100 median (us), scan 100 99 in 100 (us), scan 100 longest (us), scan 10000 (us), scan 10000 median (us), scan 10000 99 in 100 (us), scan 10000 longest (us)
measured from the system: bytes on disk, written per stored byte, most memory (KiB)
exact counts, the same in every run: keys put, lookups found, lookups not found, scan 100 entries, scan 10000 entries, found times, not found times, scan 100 times, scan 10000 times
```

### 10 million keys

```text
commit: 0b5d9426ff71884026c202954b9bf40c9f465191
date: 2026-12-29T02:10:37Z
run: https://github.com/TonHai1111/DB_Implementation/actions/runs/52428355394
machine: GitHub runner ubuntu26 20261214.36.1, Linux 7.0.0-1021-aws, 4 processors, 15.3 GiB of memory
processor: Intel(R) Xeon(R) 6975P-C
compiler: rustc 1.101.0 (4fe83d837 2026-12-22)

pattern: sequential (the whole run took 172 s)

workload: pattern sequential, keys 10000000, seed 1, value size 100, lookups 100000, scans 1000 of each width, scan widths 100,10000
settings of pli: bucket capacity 1000, open buckets 1024, a save point at 67108864 bytes of log, writes not forced to disk
settings of memory: a BTreeMap of the standard library, in memory; nothing is written to disk
settings of redb: redb 5.0.1, one table from a u64 key to bytes in the file store.redb, each put its own write transaction, committed with Durability::None, which does not force it to disk; close makes everything durable; the puts since the last durable commit are lost if the program ends without close, which is weaker than pli
settings of rocksdb: RocksDB 11.8.1 through the crate rocksdb 0.25.0, the default options of RocksDB with two changes: the database is created when it is missing, and compression is off, because pli does not compress; a key is stored as its 8 bytes with the highest byte first, so the order of the keys is the order of the numbers; the log of RocksDB is on, and no write is forced to disk; a scan is an iterator from the low key to the high key, both included

store     puts/s  lookups/s  found median (us)  found 99 in 100 (us)  found longest (us)  not found median (us)  not found 99 in 100 (us)  not found longest (us)  scan 100 (us)  scan 100 median (us)  scan 100 99 in 100 (us)  scan 100 longest (us)  scan 10000 (us)  scan 10000 median (us)  scan 10000 99 in 100 (us)  scan 10000 longest (us)  bytes on disk  written per stored byte  most memory (KiB)  keys put  lookups found  lookups not found  scan 100 entries  scan 10000 entries  found times  not found times  scan 100 times  scan 10000 times
-------  -------  ---------  -----------------  --------------------  ------------------  ---------------------  ------------------------  ----------------------  -------------  --------------------  -----------------------  ---------------------  ---------------  ----------------------  -------------------------  -----------------------  -------------  -----------------------  -----------------  --------  -------------  -----------------  ----------------  ------------------  -----------  ---------------  --------------  ----------------
pli       627171       6467            305.985               329.324             828.730                  0.620                     0.765                  19.092          346.3               311.738                  627.368                643.768           4815.5                4620.367                   5060.639                 6064.632     1250496588                     2.32             317584  10000000          50000              50000            100000            10000000        50000            50000            1000              1000
memory   6559913    1541559              1.129                 1.804              20.968                  0.035                     0.050                  19.480            5.7                 4.691                    7.086                 28.040            811.2                 693.648                    730.112                  857.537              0                     0.00            1835904  10000000          50000              50000            100000            10000000        50000            50000            1000              1000
redb       87340     525312              2.880                 4.951              56.650                  0.675                     0.811                  21.870           16.0                14.912                   30.710                 41.628           1277.0                1188.990                   1275.133                 1425.149     1155796992                     1.07            1026068  10000000          50000              50000            100000            10000000        50000            50000            1000              1000
rocksdb   906991     493839              3.346                 6.237             474.239                  0.266                     0.358                  66.115           25.4                23.351                   41.297                 83.881           2205.4                1958.864                   2025.976                 2237.586     1137452517                     2.22             318932  10000000          50000              50000            100000            10000000        50000            50000            1000              1000

timings, which change from run to run: puts/s, lookups/s, found median (us), found 99 in 100 (us), found longest (us), not found median (us), not found 99 in 100 (us), not found longest (us), scan 100 (us), scan 100 median (us), scan 100 99 in 100 (us), scan 100 longest (us), scan 10000 (us), scan 10000 median (us), scan 10000 99 in 100 (us), scan 10000 longest (us)
measured from the system: bytes on disk, written per stored byte, most memory (KiB)
exact counts, the same in every run: keys put, lookups found, lookups not found, scan 100 entries, scan 10000 entries, found times, not found times, scan 100 times, scan 10000 times

pattern: random (the whole run took 864 s)

workload: pattern random, keys 10000000, seed 1, value size 100, lookups 100000, scans 1000 of each width, scan widths 100,10000
settings of pli: bucket capacity 1000, open buckets 1024, a save point at 67108864 bytes of log, writes not forced to disk
settings of memory: a BTreeMap of the standard library, in memory; nothing is written to disk
settings of redb: redb 5.0.1, one table from a u64 key to bytes in the file store.redb, each put its own write transaction, committed with Durability::None, which does not force it to disk; close makes everything durable; the puts since the last durable commit are lost if the program ends without close, which is weaker than pli
settings of rocksdb: RocksDB 11.8.1 through the crate rocksdb 0.25.0, the default options of RocksDB with two changes: the database is created when it is missing, and compression is off, because pli does not compress; a key is stored as its 8 bytes with the highest byte first, so the order of the keys is the order of the numbers; the log of RocksDB is on, and no write is forced to disk; a scan is an iterator from the low key to the high key, both included

store     puts/s  lookups/s  found median (us)  found 99 in 100 (us)  found longest (us)  not found median (us)  not found 99 in 100 (us)  not found longest (us)  scan 100 (us)  scan 100 median (us)  scan 100 99 in 100 (us)  scan 100 longest (us)  scan 10000 (us)  scan 10000 median (us)  scan 10000 99 in 100 (us)  scan 10000 longest (us)  bytes on disk  written per stored byte  most memory (KiB)  keys put  lookups found  lookups not found  scan 100 entries  scan 10000 entries  found times  not found times  scan 100 times  scan 10000 times
-------  -------  ---------  -----------------  --------------------  ------------------  ---------------------  ------------------------  ----------------------  -------------  --------------------  -----------------------  ---------------------  ---------------  ----------------------  -------------------------  -----------------------  -------------  -----------------------  -----------------  --------  -------------  -----------------  ----------------  ------------------  -----------  ---------------  --------------  ----------------
pli       521062        158           6076.315              8051.472            8376.518               6072.732                  8053.480                8879.225         6400.3              6131.885                 8129.270               9099.606          11423.1               10891.161                  15189.130                16300.466     1250871404                     2.32             317468  10000000          50000              50000            100000            10000000        50000            50000            1000              1000
memory   1280920    1189358              0.875                 1.319              27.131                  0.645                     0.972                  29.972           12.2                10.829                   24.766                 33.778           1425.2                1271.010                   1359.670                15476.343              0                     0.00            1703304  10000000          50000              50000            100000            10000000        50000            50000            1000              1000
redb       66653     344068              2.797                 4.639              34.089                  2.783                     4.574                  28.587           17.8                16.483                   32.849                 43.886           1546.8                1434.944                   1904.036                 2093.040     2281693184                    16.50            1187056  10000000          50000              50000            100000            10000000        50000            50000            1000              1000
rocksdb   459427      70197             13.501                35.433             527.853                 15.064                    37.851                 748.548           40.1                37.504                   63.772                 85.388           2347.7                2062.512                   2998.080                18837.724     1154039402                     3.90             318804  10000000          50000              50000            100000            10000000        50000            50000            1000              1000

timings, which change from run to run: puts/s, lookups/s, found median (us), found 99 in 100 (us), found longest (us), not found median (us), not found 99 in 100 (us), not found longest (us), scan 100 (us), scan 100 median (us), scan 100 99 in 100 (us), scan 100 longest (us), scan 10000 (us), scan 10000 median (us), scan 10000 99 in 100 (us), scan 10000 longest (us)
measured from the system: bytes on disk, written per stored byte, most memory (KiB)
exact counts, the same in every run: keys put, lookups found, lookups not found, scan 100 entries, scan 10000 entries, found times, not found times, scan 100 times, scan 10000 times

pattern: drifting (the whole run took 198 s)

workload: pattern drifting, keys 10000000, seed 1, value size 100, lookups 100000, scans 1000 of each width, scan widths 100,10000
settings of pli: bucket capacity 1000, open buckets 1024, a save point at 67108864 bytes of log, writes not forced to disk
settings of memory: a BTreeMap of the standard library, in memory; nothing is written to disk
settings of redb: redb 5.0.1, one table from a u64 key to bytes in the file store.redb, each put its own write transaction, committed with Durability::None, which does not force it to disk; close makes everything durable; the puts since the last durable commit are lost if the program ends without close, which is weaker than pli
settings of rocksdb: RocksDB 11.8.1 through the crate rocksdb 0.25.0, the default options of RocksDB with two changes: the database is created when it is missing, and compression is off, because pli does not compress; a key is stored as its 8 bytes with the highest byte first, so the order of the keys is the order of the numbers; the log of RocksDB is on, and no write is forced to disk; a scan is an iterator from the low key to the high key, both included

store     puts/s  lookups/s  found median (us)  found 99 in 100 (us)  found longest (us)  not found median (us)  not found 99 in 100 (us)  not found longest (us)  scan 100 (us)  scan 100 median (us)  scan 100 99 in 100 (us)  scan 100 longest (us)  scan 10000 (us)  scan 10000 median (us)  scan 10000 99 in 100 (us)  scan 10000 longest (us)  bytes on disk  written per stored byte  most memory (KiB)  keys put  lookups found  lookups not found  scan 100 entries  scan 10000 entries  found times  not found times  scan 100 times  scan 10000 times
-------  -------  ---------  -----------------  --------------------  ------------------  ---------------------  ------------------------  ----------------------  -------------  --------------------  -----------------------  ---------------------  ---------------  ----------------------  -------------------------  -----------------------  -------------  -----------------------  -----------------  --------  -------------  -----------------  ----------------  ------------------  -----------  ---------------  --------------  ----------------
pli       627293       3229            304.998               330.163             652.059                304.796                   327.830                 645.074          353.5               315.139                  631.408                645.639           4996.7                4671.416                   5123.076                 5833.220     1250496588                     2.32             317316  10000000          50000              50000            100000            10000000        50000            50000            1000              1000
memory   6074124    1074718              0.955                 1.606              29.013                  0.723                     1.351                  22.634            5.5                 4.330                    6.434                 27.326            800.1                 683.786                    724.740                  826.724              0                     0.00            1822292  10000000          50000              50000            100000            10000000        50000            50000            1000              1000
redb       84637     321798              2.958                 5.124              30.447                  2.929                     5.097                  35.069           19.1                17.788                   37.084                 44.331           1921.8                1639.483                   2449.561                 2625.828     2281705472                     1.97            1183816  10000000          50000              50000            100000            10000000        50000            50000            1000              1000
rocksdb   732511     279873              3.278                 6.803             720.743                  3.234                     6.679                  60.763           27.2                24.621                   45.238                 84.775           2127.4                1845.194                   2088.220                11514.017     1140735073                     3.19             318692  10000000          50000              50000            100000            10000000        50000            50000            1000              1000

timings, which change from run to run: puts/s, lookups/s, found median (us), found 99 in 100 (us), found longest (us), not found median (us), not found 99 in 100 (us), not found longest (us), scan 100 (us), scan 100 median (us), scan 100 99 in 100 (us), scan 100 longest (us), scan 10000 (us), scan 10000 median (us), scan 10000 99 in 100 (us), scan 10000 longest (us)
measured from the system: bytes on disk, written per stored byte, most memory (KiB)
exact counts, the same in every run: keys put, lookups found, lookups not found, scan 100 entries, scan 10000 entries, found times, not found times, scan 100 times, scan 10000 times
```

### The side trial with wide scans

Not a run of the workflow: one run in a Docker container on a Mac, on
2026-12-28, at commit `0b5d942`. The machine is described under
[a side trial with wider scans](#a-side-trial-with-wider-scans). For each
pattern the command was:

```text
pli-compare --stores pli,redb,rocksdb --pattern <pattern> --keys 1000000 --seed 1
  --lookups 1000 --scans 50 --scan-widths 10000,100000,300000
  --bucket-capacity 1000 --open-buckets 1024
```

```text
pattern: sequential (the whole run took 31 s)

workload: pattern sequential, keys 1000000, seed 1, value size 100, lookups 1000, scans 50 of each width, scan widths 10000,100000,300000
settings of pli: bucket capacity 1000, open buckets 1024, a save point at 67108864 bytes of log, writes not forced to disk
settings of redb: redb 5.0.1, one table from a u64 key to bytes in the file store.redb, each put its own write transaction, committed with Durability::None, which does not force it to disk; close makes everything durable; the puts since the last durable commit are lost if the program ends without close, which is weaker than pli
settings of rocksdb: RocksDB 11.8.1 through the crate rocksdb 0.25.0, the default options of RocksDB with two changes: the database is created when it is missing, and compression is off, because pli does not compress; a key is stored as its 8 bytes with the highest byte first, so the order of the keys is the order of the numbers; the log of RocksDB is on, and no write is forced to disk; a scan is an iterator from the low key to the high key, both included

store    puts/s  lookups/s  found median (us)  found 99 in 100 (us)  found longest (us)  not found median (us)  not found 99 in 100 (us)  not found longest (us)  scan 10000 (us)  scan 10000 median (us)  scan 10000 99 in 100 (us)  scan 10000 longest (us)  scan 100000 (us)  scan 100000 median (us)  scan 100000 99 in 100 (us)  scan 100000 longest (us)  scan 300000 (us)  scan 300000 median (us)  scan 300000 99 in 100 (us)  scan 300000 longest (us)  bytes on disk  written per stored byte  most memory (KiB)  keys put  lookups found  lookups not found  scan 10000 entries  scan 100000 entries  scan 300000 entries  found times  not found times  scan 10000 times  scan 100000 times  scan 300000 times
-------  ------  ---------  -----------------  --------------------  ------------------  ---------------------  ------------------------  ----------------------  ---------------  ----------------------  -------------------------  -----------------------  ----------------  -----------------------  --------------------------  ------------------------  ----------------  -----------------------  --------------------------  ------------------------  -------------  -----------------------  -----------------  --------  -------------  -----------------  ------------------  -------------------  -------------------  -----------  ---------------  ----------------  -----------------  -----------------
pli      451248       5251            377.334               427.501             451.126                  0.708                     2.000                   2.458           5451.9                5286.846                   5847.930                 5847.930           56387.9                54035.960                   80513.522                 80513.522          183622.0               172273.570                  181534.799                181534.799      125064108                     2.32              82352   1000000            500                500              500000              5000000             15000000          500              500                50                 50                 50
redb     134402     474073              3.708                 8.291              14.708                  0.541                     0.584                  16.125            974.2                 856.044                    998.961                  998.961            7792.6                 5429.096                    8535.853                  8535.853           20716.3                15008.202                   17021.581                 17021.581      142610432                     1.07             181004   1000000            500                500              500000              5000000             15000000          500              500                50                 50                 50
rocksdb  617794     343809              4.250                 8.292              24.792                  1.000                     1.167                  34.667           1923.0                1772.337                   2020.421                 2020.421           21921.7                18443.668                   23449.971                 23449.971           66530.4                56415.381                   64922.443                 64922.443      113811255                     1.74             101804   1000000            500                500              500000              5000000             15000000          500              500                50                 50                 50

timings, which change from run to run: puts/s, lookups/s, found median (us), found 99 in 100 (us), found longest (us), not found median (us), not found 99 in 100 (us), not found longest (us), scan 10000 (us), scan 10000 median (us), scan 10000 99 in 100 (us), scan 10000 longest (us), scan 100000 (us), scan 100000 median (us), scan 100000 99 in 100 (us), scan 100000 longest (us), scan 300000 (us), scan 300000 median (us), scan 300000 99 in 100 (us), scan 300000 longest (us)
measured from the system: bytes on disk, written per stored byte, most memory (KiB)
exact counts, the same in every run: keys put, lookups found, lookups not found, scan 10000 entries, scan 100000 entries, scan 300000 entries, found times, not found times, scan 10000 times, scan 100000 times, scan 300000 times

pattern: random (the whole run took 39 s)

workload: pattern random, keys 1000000, seed 1, value size 100, lookups 1000, scans 50 of each width, scan widths 10000,100000,300000
settings of pli: bucket capacity 1000, open buckets 1024, a save point at 67108864 bytes of log, writes not forced to disk
settings of redb: redb 5.0.1, one table from a u64 key to bytes in the file store.redb, each put its own write transaction, committed with Durability::None, which does not force it to disk; close makes everything durable; the puts since the last durable commit are lost if the program ends without close, which is weaker than pli
settings of rocksdb: RocksDB 11.8.1 through the crate rocksdb 0.25.0, the default options of RocksDB with two changes: the database is created when it is missing, and compression is off, because pli does not compress; a key is stored as its 8 bytes with the highest byte first, so the order of the keys is the order of the numbers; the log of RocksDB is on, and no write is forced to disk; a scan is an iterator from the low key to the high key, both included

store    puts/s  lookups/s  found median (us)  found 99 in 100 (us)  found longest (us)  not found median (us)  not found 99 in 100 (us)  not found longest (us)  scan 10000 (us)  scan 10000 median (us)  scan 10000 99 in 100 (us)  scan 10000 longest (us)  scan 100000 (us)  scan 100000 median (us)  scan 100000 99 in 100 (us)  scan 100000 longest (us)  scan 300000 (us)  scan 300000 median (us)  scan 300000 99 in 100 (us)  scan 300000 longest (us)  bytes on disk  written per stored byte  most memory (KiB)  keys put  lookups found  lookups not found  scan 10000 entries  scan 100000 entries  scan 300000 entries  found times  not found times  scan 10000 times  scan 100000 times  scan 300000 times
-------  ------  ---------  -----------------  --------------------  ------------------  ---------------------  ------------------------  ----------------------  ---------------  ----------------------  -------------------------  -----------------------  ----------------  -----------------------  --------------------------  ------------------------  ----------------  -----------------------  --------------------------  ------------------------  -------------  -----------------------  -----------------  --------  -------------  -----------------  ------------------  -------------------  -------------------  -----------  ---------------  ----------------  -----------------  -----------------
pli      389067        265           3755.217              4128.009            4256.968               3757.133                  4067.968                4418.718           9559.3                9285.438                  11220.984                11220.984           63402.4                60347.891                   62497.479                 62497.479          190189.5               178470.414                  187389.268                187389.268      125086860                     2.32              77984   1000000            500                500              500000              5000000             15000000          500              500                50                 50                 50
redb     118093     314906              2.542                 6.500              19.709                  2.542                     6.416                  13.917           1138.2                1063.877                   1135.003                 1135.003            9022.0                 5755.430                    9860.398                  9860.398           23054.3                16080.079                   18528.793                 18528.793      165564416                     1.53             231952   1000000            500                500              500000              5000000             15000000          500              500                50                 50                 50
rocksdb  383765     156697              5.959                10.459              15.875                  6.875                    10.000                  35.834           2035.0                1856.838                   2152.172                 2152.172           23687.0                20228.713                   24550.473                 24550.473           69923.3                60544.681                   70385.412                 70385.412      115731247                     1.75             101700   1000000            500                500              500000              5000000             15000000          500              500                50                 50                 50

timings, which change from run to run: puts/s, lookups/s, found median (us), found 99 in 100 (us), found longest (us), not found median (us), not found 99 in 100 (us), not found longest (us), scan 10000 (us), scan 10000 median (us), scan 10000 99 in 100 (us), scan 10000 longest (us), scan 100000 (us), scan 100000 median (us), scan 100000 99 in 100 (us), scan 100000 longest (us), scan 300000 (us), scan 300000 median (us), scan 300000 99 in 100 (us), scan 300000 longest (us)
measured from the system: bytes on disk, written per stored byte, most memory (KiB)
exact counts, the same in every run: keys put, lookups found, lookups not found, scan 10000 entries, scan 100000 entries, scan 300000 entries, found times, not found times, scan 10000 times, scan 100000 times, scan 300000 times

pattern: drifting (the whole run took 32 s)

workload: pattern drifting, keys 1000000, seed 1, value size 100, lookups 1000, scans 50 of each width, scan widths 10000,100000,300000
settings of pli: bucket capacity 1000, open buckets 1024, a save point at 67108864 bytes of log, writes not forced to disk
settings of redb: redb 5.0.1, one table from a u64 key to bytes in the file store.redb, each put its own write transaction, committed with Durability::None, which does not force it to disk; close makes everything durable; the puts since the last durable commit are lost if the program ends without close, which is weaker than pli
settings of rocksdb: RocksDB 11.8.1 through the crate rocksdb 0.25.0, the default options of RocksDB with two changes: the database is created when it is missing, and compression is off, because pli does not compress; a key is stored as its 8 bytes with the highest byte first, so the order of the keys is the order of the numbers; the log of RocksDB is on, and no write is forced to disk; a scan is an iterator from the low key to the high key, both included

store    puts/s  lookups/s  found median (us)  found 99 in 100 (us)  found longest (us)  not found median (us)  not found 99 in 100 (us)  not found longest (us)  scan 10000 (us)  scan 10000 median (us)  scan 10000 99 in 100 (us)  scan 10000 longest (us)  scan 100000 (us)  scan 100000 median (us)  scan 100000 99 in 100 (us)  scan 100000 longest (us)  scan 300000 (us)  scan 300000 median (us)  scan 300000 99 in 100 (us)  scan 300000 longest (us)  bytes on disk  written per stored byte  most memory (KiB)  keys put  lookups found  lookups not found  scan 10000 entries  scan 100000 entries  scan 300000 entries  found times  not found times  scan 10000 times  scan 100000 times  scan 300000 times
-------  ------  ---------  -----------------  --------------------  ------------------  ---------------------  ------------------------  ----------------------  ---------------  ----------------------  -------------------------  -----------------------  ----------------  -----------------------  --------------------------  ------------------------  ----------------  -----------------------  --------------------------  ------------------------  -------------  -----------------------  -----------------  --------  -------------  -----------------  ------------------  -------------------  -------------------  -----------  ---------------  ----------------  -----------------  -----------------
pli      476348       2591            377.501               426.960             805.460                377.209                   746.377                 773.960           5725.4                5468.429                   5944.097                 5944.097           55823.8                53820.374                   54807.001                 54807.001          186003.6               174385.735                  187148.098                187148.098      125064108                     2.32              81840   1000000            500                500              500000              5000000             15000000          500              500                50                 50                 50
redb     128034     278180              3.875                 7.333               8.000                  3.958                     6.834                  16.375           1317.5                1257.628                   1324.628                 1324.628           10289.9                 6775.641                   13449.239                 13449.239           24439.9                17099.956                   19149.752                 19149.752      285216768                     1.96             278484   1000000            500                500              500000              5000000             15000000          500              500                50                 50                 50
rocksdb  562295     227693              4.042                 7.917              15.208                  4.042                     7.959                  28.250           1956.3                1767.004                   2214.963                 2214.963           21513.6                18481.542                   21341.590                 21341.590           65401.2                56037.378                   65486.942                 65486.942      114135269                     1.74             101808   1000000            500                500              500000              5000000             15000000          500              500                50                 50                 50

timings, which change from run to run: puts/s, lookups/s, found median (us), found 99 in 100 (us), found longest (us), not found median (us), not found 99 in 100 (us), not found longest (us), scan 10000 (us), scan 10000 median (us), scan 10000 99 in 100 (us), scan 10000 longest (us), scan 100000 (us), scan 100000 median (us), scan 100000 99 in 100 (us), scan 100000 longest (us), scan 300000 (us), scan 300000 median (us), scan 300000 99 in 100 (us), scan 300000 longest (us)
measured from the system: bytes on disk, written per stored byte, most memory (KiB)
exact counts, the same in every run: keys put, lookups found, lookups not found, scan 10000 entries, scan 100000 entries, scan 300000 entries, found times, not found times, scan 10000 times, scan 100000 times, scan 300000 times
```
