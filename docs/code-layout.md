# Code layout: where source and tests go

These are the rules for the Rust code in this repository. Every change follows
them, whether a person or an agent writes it.

Agreed 2026-12-27. Built so far: the workspace, the `engine` crate with nine
modules, `interval`, `bucket`, `bucket_file`, `interval_index`, `log`,
`open_buckets`, the open buckets with their owned ranges, which the store
keeps its open buckets in, and
`key`, the key types of milestone 4, which the other six use, with the
distance between two number keys and the buckets of the range index nearest
first, which the store's search for the nearest keys uses, and `column` and
`column_file`, the columns of a table and the column file, the second kind
of bucket file, which the table writes its full buckets as, the `local`
crate with a `Store` that takes a key type, has several open buckets, each owning a part of the
key space, writes full buckets to disk, deletes a key, scans a key range,
gives the k keys nearest to a key when its keys are numbers,
counts the bucket files it reads, keeps its data across a clean close, writes
every bucket file and list under a temporary name first and removes leftover
temporary files when it is opened, adds every put and delete to a log before
it confirms it, makes save points, gets back what the log holds when it
is opened after a crash of its program, and, with an option, forces the log
to disk before it confirms a write and counts those forcings, and holds a
lock on its folder, so that a second open of the folder is refused, is
opened only if it is there, says what it holds, can be shared between
threads, which read while others write, lines the writes of several threads
up and adds the ones that wait together to the log with one write, and whose
folder is checked for damage, for any key type, and is asked for the key
type of its store, its
`Options` and its store list, the `columnar` crate with a `Table` that is
made on a folder from a `Description`, its columns and its projections,
checked against the rules of the model, written into the folder as the
file `table-description`, closed and opened again, that holds a lock
on its folder, takes rows, each into every projection, keeps them in open
buckets of the engine, writes a full bucket as a column file, gives a
projection back whole, answers a range query, a `Query`, with the rows of
one projection whose indexed value is in a range and the columns the query
names, checks the conditions of the query on other columns of the
projection row by row, reading only the column files the index of the projection gives and
of them only the columns that are needed, counts the files and the bytes
it reads for that, computes a list of `Aggregate` over the rows a query
selects, a count, and the sum, the lowest, the highest and the average of a
column, and is opened again as it was closed: a close writes
the rows that wait in memory as column files and then the table's list,
the file `table-list`, and an open reads the list, removes what a crash
left behind, and refuses a list it cannot use and a column file that is
missing, and has a log, the file `log`, the log of the engine, to which
every row is added whole before its insert is confirmed, so that a table
that was dropped without a close gets its rows back when it is opened,
makes save points, at a close and when the log has grown large, and, with
an option, forces the log to disk before an insert returns, and deletes
rows, by their row numbers or by a `Query`: a delete puts the row number
onto a list of deleted rows, which every query skips, changes no column
file, is added to the log before it is confirmed, and is written into the
folder as the file `deleted-rows` at a save point, and
the `e2e` crate with a smoke test of the engine, a test of the bucket, a test
of the bucket file, a test of the range index, a put-and-get test of the store,
a test of the store writing full buckets to disk, a test of keys that are
put again, a test of scans of a key range, a test of reopening a closed
store, a small run of the performance program, a test of the several open
buckets, a test of keys that are deleted, a test of leftover temporary
files, a test of the engine's log and a test of recovery after a store is
dropped without a close, run under both settings of the option to force
writes to disk, and a test of the lock on the store's folder, and a session of the
command-line program, and a test that kills a program that writes to a
store, at many moments, and checks the store each time, and a test that
reads the five kept stores under `e2e/tests/data/`, and a check that no code
of a file format uses the byte order or the number sizes of the machine,
and a test of one thread writing to a store while four threads read it,
and a test of eight threads writing to one store,
and a test of the checksum in the files of the kept stores and of a store
written now,
and a test of the four key types and of intervals of each of them,
and a test of a store with a bucket file of another key type, which is
refused,
and a test of a store of text keys, one of floating-point keys and one of
signed whole numbers, each refused when it is opened as a store of `u64`
keys,
and a test of the check of a folder with a store of text keys and one of
floating-point keys,
and a test of the open buckets of the engine with text keys and with
floating-point keys,
and a test of the k nearest keys of a store, for the three key types that
are numbers,
and a test of the column file with 29 columns,
and a test of a table and its description,
and a test of rows inserted into a table,
and a test of range queries on a table,
and a test of a table closed and opened again,
and a test of a table dropped without a close and opened again,
and a test of rows deleted from a table,
and a test of queries with conditions on a table,
and a test of counts, sums, lowest and highest values and averages over
the rows of queries on a table,
and the
`bench` crate
with the performance program `pli-bench`, which has the options
`--sync-writes`, `--deletes`, `--writers`, `--readers` and `--key-type`, and
`--nearest` and `--nearest-k` for nearest searches on a store of number keys, and the `cli` crate with the command-line program `pli`,
which has the command `nearest` for the nearest search on a store of number keys,
and the `compare` crate with the comparison program `pli-compare`, which
runs one workload against this project's store, a plain map in memory and
redb, the first store from outside, and against RocksDB when it is built
with the feature `rocksdb`,
after a check that each store gives the answers of a plain map,
a set of tests that every adapter must pass, run for the three stores,
and its end-to-end tests, a small run for each load pattern with the three
stores and a small run
with a store that answers wrongly on purpose and is left out.
Everything else is marked "(later)".

## Keeping this page current

This page must always describe the code as it is on `main`.

- Every change that adds, moves, renames or removes a crate, a module, a test
  folder or a check command updates this page in the same pull request.
- Every pull request is checked against this page. If the code and the page
  disagree after the change, the change is not done.
- A change that needs to break a rule changes the rule here, in the same pull
  request, and says why.
- Things planned but not built are marked "(later)". The mark is removed by
  the pull request that builds them.

## Rust words used here

- **Crate:** one unit that Cargo builds, a library or a program. It has its own
  `Cargo.toml` and its own `src/` folder.
- **Workspace:** a folder that holds several crates and builds and tests them
  together. Its root `Cargo.toml` only lists the member crates.
- **Module:** a named part inside a crate, normally one file.

## Top level

One repository, one Cargo workspace at the root.

```
Cargo.toml     the workspace file: lists the member crates, nothing else
Cargo.lock     exact dependency versions, shared by all crates, committed
engine/        crate pli-engine: key intervals, buckets, the bucket file,
               the range index, an IB-Tree, and the log, now; IB+-Tree
               (later)
local/         crate pli-local: the portable store: several open buckets
               with their own key ranges, full buckets go to disk, a key
               is deleted, a key range is scanned, and a closed store is
               opened again with its data; files are written under a
               temporary name and renamed when complete; every put and
               delete goes into a log first, and a store whose program
               crashed is opened again with everything it had confirmed
columnar/      crate pli-columnar: the portable columnar database, so
               far a table, its description and its rows: a table is
               made on a folder from a description of its columns and
               its projections, closed, and opened again; it holds a
               lock on its folder; rows are inserted into it, each
               into every projection, a projection is read back
               whole, and a range query gives the rows of one
               projection whose indexed value is in a range, with the
               columns it names, and a query may add conditions on
               other columns of its projection, which are checked
               row by row; a close writes the rows that wait
               in memory and the table's list, and an open reads the
               list and has the table as it was closed; every row
               goes into the log of the table first, and a table
               whose program crashed is opened again with every row
               it had confirmed; rows are deleted, by their row
               numbers or by a query, onto a list of deleted rows
               that every query skips, and no column file changes;
               a count, and the sum, the lowest, the highest and the
               average of a column are computed over the rows a query
               selects, with only the needed columns read
cloud/         crate pli-cloud: the distributed layer       (later)
e2e/           crate pli-e2e: end-to-end tests only
bench/         crate pli-bench: the performance program, a library
               with one run, with nearest searches on number keys, and
               a program that prints its table
cli/           crate pli-cli: the command-line program pli, a library
               with one function that runs a command and a program
               that calls it: put, get, delete, scan, stats, check,
               on a store of any of the four key types, and nearest
               on a store of number keys
compare/       crate pli-compare: the comparison program, a library and
               a program that runs one workload against several
               key-value stores and prints one table; so far this
               project's store, a plain map in memory, redb, and
               RocksDB with the Cargo feature rocksdb; before a
               store is timed, its answers are checked against a
               plain map
docs/          the roadmap, the milestone pages, this file,
               file-formats.md: the files of a store folder and of a
               table folder, and the rule for a change of a format,
               and comparison-1.md: the
               first report of the comparison program
.gitattributes marks everything under e2e/tests/data/ as binary, so git
               changes no byte of it on any system
.github/       the workflows: CI (workflows/ci.yml), on every pull
               request, and the comparison (workflows/compare.yml),
               started by hand
.claude/skills/  skills for the agent: one folder for each routine job,
               with a page of instructions and its scripts
cpp/ python/ simulation/ data/ results/    the papers' research code
```

- A crate is added only by the issue that first needs it. The workspace has
  seven members so far, `engine/`, `local/`, `columnar/`, `bench/`, `cli/`,
  `compare/` and `e2e/`.
- The research code is reference material. Rust work does not change anything
  under `cpp/`, `python/`, `simulation/`, `data/` or `results/`.
- `/target/` (Cargo's build output) is never committed.

## Which crate may use which

```
pli-local    ─┐
pli-columnar ─┼─>  pli-engine
pli-cloud    ─┘
pli-bench  ──>  pli-local, and pli-cloud (later)
pli-cli    ──>  pli-local
pli-compare ─>  pli-local, pli-bench, and from outside the workspace redb,
                and rocksdb with the feature rocksdb
pli-e2e    ──>  all of the above
```

So far `pli-e2e` uses `pli-engine`, `pli-local`, `pli-columnar`, `pli-bench`,
`pli-cli` and `pli-compare`, the six crates there are. `pli-local` uses
`pli-engine` for its buckets, bucket files and range index. `pli-columnar`
uses `pli-engine` only, for the column types, the function `crc32`, the
open buckets, the key types, the interval, the range index, the column
file and the log, and not `pli-local`: the two stores are built on the engine side by side. `pli-bench` uses `pli-local`
only, and so does `pli-cli`. `pli-compare` uses `pli-local` and `pli-bench`.
Each crate that writes files in its tests uses `tempfile` as a dev-dependency:
all seven so far. `pli-compare` is the one crate with a dependency from
outside the workspace other than `tempfile`: the crate `redb`, in its
newest released version, 5.0.1, for the store it compares with, and, only
with its Cargo feature `rocksdb`, the crate `rocksdb`, 0.25.0, with the
crate's default features off. No other
crate has any other dependency from
outside the workspace, and the engine and the stores never depend on a
store from outside; the CRC-32 of the bucket file is written in
`pli-engine` itself, the log of `pli-engine` uses it for its records, and
`pli-local` uses that same function, `crc32`, for its store list, and
`pli-columnar` for its description file and its table's list.
`pli-local` writes and reads its log with the log of `pli-engine`, and so
does `pli-columnar` for the log of a table.

- `pli-engine` uses no other crate of this workspace, and has no network code.
- `pli-local`, `pli-columnar` and `pli-cloud` use `pli-engine` through its
  public functions only. The engine never uses them. `pli-columnar` does
  not use `pli-local`, and has no dependency from outside the workspace
  apart from `tempfile` for its tests. Nothing uses it yet except `pli-e2e`.
- Nothing uses `pli-e2e`.
- `pli-bench` uses the stores the way a user would, through their public
  functions only. Nothing uses it except `pli-e2e`, which runs it at a small
  size, through `run` and through `program`, and `pli-compare`, which takes `Pattern` and the key generator,
  `keys`, from it. Its random numbers come from a small generator written in
  the crate.
- `pli-cli` uses the portable store through its public functions only, and
  nothing from outside the workspace: it reads its arguments by hand, as
  `pli-bench` does. Nothing uses it except `pli-e2e`, which runs a session
  through its library function.
- `pli-compare` uses `pli-local` for this project's store, through its
  public functions only, and `pli-bench` for `Pattern` and the key
  generator, so that both programs load the same keys for the same pattern,
  count and seed. From outside the workspace it uses the crate `redb`, a
  store it compares with, the crate `rocksdb` when the feature `rocksdb` is
  on, and `tempfile` in its tests, and nothing else: it
  reads its arguments by hand, as `pli-bench` does. A store from outside is
  a dependency of this crate only. Inside it, a store is used through the trait `KvStore` and in no
  other way. Nothing uses it except `pli-e2e`, which runs it at a small
  size through its library function.

## Inside one crate

```
engine/
  Cargo.toml
  src/
    lib.rs         declares the modules and the public API; little logic
    interval.rs    one module per concept, one file per module;
                   Interval<K>, a range of keys of any type K that is a
                   Key, closed at both ends; Interval alone is
                   Interval<u64>; low and high return a reference to
                   the key, and contains takes one; for a K that is
                   a NumberKey, distance_to takes a key and gives the
                   least distance a key of the interval can have to it
    bucket.rs      Bucket<K>: entries in arrival order, up to a capacity,
                   with keys of any type K that is a Key; an Entry<K>
                   is a put with a value or a delete with no value;
                   Bucket alone is Bucket<u64> and Entry alone is
                   Entry<u64>; insert and delete take a key, get takes
                   a reference to one, Entry::key returns a reference,
                   and interval returns an Interval<K>
    bucket_file.rs write a Bucket<K> of any key type to a file and read
                   it back: read_bucket_file is told the key type it
                   expects as a type parameter; the file format, version
                   3, in which one byte after the format version names
                   the key type and a key is the bytes Key::write_to
                   writes, is described at the top of the file, and
                   version 2, with no key type, and version 1, with puts
                   only, are still read, as files of u64 keys;
                   BucketFileError has WrongKeyType for a file read as
                   another key type than its own, UnknownKeyType for a
                   key type the code does not know, and BadKey for a key
                   whose bytes cannot be read, and the checksum is
                   checked before any key is read;
                   read_bucket_file_key_type reads only the start of a
                   file and returns its key type; crc32, the checksum of the files, is public;
                   it takes 8 bytes of its input in one step, with 8
                   tables that the compiler works out from the polynomial
                   in a const, and its unit tests compare it with the
                   CRC-32 computed one bit at a time;
                   a file is written under a temporary name, its name
                   with `.tmp` at the end, and renamed when complete
    column.rs      ColumnType, the type of a column of a table: Int,
                   Float and Text, with tag, 1, 2 and 3, from_tag, and
                   name and from_name with the names int, float and
                   text; Column, the values of one column for the rows
                   of one file, an i64, an f64 or text for each row, or
                   no value, a missing value; from_ints, from_floats and
                   from_texts make one from a list of values;
                   column_type, rows, has_missing and is_present; value
                   gives the value of a row as a ColumnValue, which
                   borrows a text and does not copy it; a text column
                   is one String with the texts of all rows and a list
                   of where each starts, and not a String for each row;
                   a column with missing values has one bit for each
                   row
    column_file.rs the column file, the second kind of bucket file, for
                   the rows of one bucket of a projection of a table,
                   laid out by column; the file format, version 1, with
                   the marker PLICOLMN, is described at the top of the
                   file: a header, a directory with one line for the
                   row numbers and one for each column, with the type,
                   the start, the length and the CRC-32 of the part,
                   a CRC-32 of the header and the directory, and then
                   the parts; write_column_file takes a path, the row
                   numbers and the columns, writes the file under a
                   temporary name, its name with `.tmp` at the end
                   (COLUMN_FILE_TEMPORARY_SUFFIX), and renames it, and
                   refuses columns with another number of rows than
                   there are row numbers before anything is written;
                   open_column_file reads and checks the header and the
                   directory only and gives a ColumnFile, with rows,
                   column_count and column_type; read_row_numbers and
                   read_column read one part by itself and check its
                   checksum, and a text column that is read takes
                   memory a fixed number of times; bytes_read says how
                   many bytes of the file were read so far;
                   ColumnFileError, with Io, BadMarker, UnknownVersion,
                   Truncated, ChecksumMismatch with the part as a
                   ColumnFilePart, the header, the row numbers or a
                   column by its position, UnknownColumnType, NotUtf8
                   and WrongContent for a part whose content does not
                   fit the number of rows; a damaged part does not stop
                   the reading of the other parts; the table of
                   pli-columnar writes its full buckets as column files
    interval_index.rs  IntervalIndex<K> and BucketId: which buckets can
                   hold keys in a range, with keys of any type K that
                   is a Key; IntervalIndex alone is IntervalIndex<u64>;
                   insert takes an Interval<K> and a BucketId, and
                   search a reference to an Interval<K>; inside it is
                   the IB-Tree, an interval B-tree in memory, with its
                   nodes, which hold keys of type K, and the constant
                   NODE_CAPACITY in this same file; for a K that is a
                   NumberKey, nearest_first takes a key and returns
                   NearestFirst, an iterator over every bucket as its
                   id with the distance_to of its interval, nearest
                   first and at the same distance the lower id first,
                   a bucket with several intervals once; it works
                   through the tree from the top and puts off the
                   children that are further away, and a comment says
                   why the order is right
    log.rs         the log: LogRecord<K>, a put or a delete with a key of
                   any type K that is a Key; LogRecord alone is
                   LogRecord<u64>, and LogWriter and LogContents take
                   the key type the same way; LogWriter creates
                   a log file or opens one to add to it, adds a list of
                   records with one write, and forces the file to disk
                   with its own function; read_log, which is told the
                   key type it expects, returns every complete
                   record as LogContents, with whether the file ended
                   with a damaged or half-written part and how many of
                   its bytes are good; LogError; the writer cuts a
                   damaged end off when it opens a log, and cuts off
                   what a failed write left, or else refuses every
                   later list of records; the file format, in which
                   every record has its length and a CRC-32 checksum,
                   is described at the top of the file: version 2,
                   which names the key type of the file and is the one
                   a new log gets, and version 1, with no key type,
                   which is still read, as a log of u64 keys, and
                   added to as it is, because a record of a u64 key
                   has the same bytes in both; a log of another key
                   type than the one asked for, and one with an
                   unknown key type, are refused and not changed;
                   file_len is the length of the log file, and clear
                   starts the log again, empty, as version 2; the store
                   writes its log with this, and so does the table of
                   pli-columnar, with u64 keys
    key.rs         what a key is: the trait Key, a total order and bytes
                   that are the same on every machine, with write_to and
                   read_from; KeyType, the four key types with the number
                   a file stores for each, 1 to 4, and their names; Key
                   for u64 and i64, 8 bytes little-endian, for FloatKey,
                   an f64 that is not "not a number" and whose -0.0 is
                   0.0, written as its bits, and for String, its length
                   as a u32 and its bytes in UTF-8; KeyError; the text
                   of a key, for a command line and a line of output,
                   never written into a file: to_text gives it and
                   from_text reads it, None for text that is not a key
                   of the type; decimal digits for u64 and i64, what {}
                   gives for the f64 of a FloatKey, with inf and -inf,
                   "not a number" refused and -0 read as 0, and the key
                   itself for String; check of pli-local uses the text
                   for Problem::KeyOutsideRange; the trait NumberKey,
                   a Key with a type Distance and a function distance,
                   for u64 and i64, the exact difference as a u64, and
                   for FloatKey, the difference as a FloatKey, never
                   below zero, and not for String;
                   interval.rs, bucket.rs, interval_index.rs,
                   bucket_file.rs, log.rs and open_buckets.rs use it
    open_buckets.rs  OpenBuckets<K>: the open buckets, in the order of
                   the ranges they own, with keys of any type K that is
                   a Key; OpenBuckets alone is OpenBuckets<u64>; it is
                   given the highest number of open buckets and the
                   capacity of each; a range is described without
                   arithmetic on keys: every bucket but the first has a
                   start, its lowest key, and owns the keys from its
                   start up to the key below the start of the next; the
                   first owns every key below the start of the second,
                   the last every key from its start up, and one open
                   bucket owns every key; owner finds the bucket that
                   owns a key; put and delete add an entry to it and
                   hand out the bucket when that filled it; then, while
                   there are fewer open buckets than the highest
                   number, the range is split in two: with the keys the
                   bucket held in ascending order, the upper half
                   starts at the key in the middle, the upper one of
                   the two when their number is even, or at the lowest
                   key above it when that is the lowest key, and a
                   bucket whose keys are all equal is not split;
                   add_put and add_delete add an entry and leave a full
                   bucket in its place, bucket and buckets show the
                   buckets, and take_and_split hands one out and splits
                   its range, which is what the store does, so that a
                   reader finds a full bucket until its file is
                   complete; take hands a bucket out without a split,
                   and take_all every bucket that holds entries, for a
                   save point; starts gives the starts, and from_starts
                   makes the open buckets again from them, also when
                   there are more of them than the highest number
                   allows; count, max_open and capacity
  tests/
    interval.rs    integration tests, one file per behaviour
    bucket.rs      the bucket through the public API
    bucket_file.rs the bucket file through the public API
    interval_index.rs  the range index through the public API
    log.rs         the log through the public API
    key.rs         the key types through the public API
    open_buckets.rs  the open buckets through the public API
    column_file.rs the columns and the column file through the public
                   API
    put_get.rs     (later)
    data/          small test inputs (later)
  benches/         performance measurements (later)
```

- One concept, one file. When a file grows past what can be read in one
  sitting, it becomes a folder (`ib_tree/mod.rs` plus parts).
- Only what another crate needs is marked `pub`. Everything else stays private.

The `local` crate has the same shape:

```
local/
  Cargo.toml
  src/
    lib.rs         declares the modules and the public API; exports
                   Interval, Key, KeyType, FloatKey and NumberKey from
                   pli-engine, so a user of the store needs only this
                   crate
    store.rs       Store<K>, a store of keys of any type K that is a
                   Key; Store alone is Store<u64>: open, open_with,
                   open_existing, open_existing_with, put, delete, get,
                   scan, counts, stats, close, and nearest for a K that
                   is a NumberKey; put and delete take a
                   key, get takes a reference to one, and scan takes an
                   Interval<K> and returns the keys as K; nearest takes
                   a reference to a key and a number k and returns the
                   k keys of the store nearest to the key, each with
                   its value, nearest first and of two at the same
                   distance the lower key first, never a deleted key,
                   and a key put again with its newest value; under
                   the lock of the state it copies the entries of the
                   open buckets that can matter, from the open bucket
                   that owns the key outwards, and takes the index as
                   it is, which the state keeps in an Arc for this;
                   then, without a lock, it reads the bucket files in
                   the order of IntervalIndex::nearest_first and stops
                   when it has k keys and the next file is further
                   away than the last of them; a store of String keys
                   has no nearest, a call does not compile, and the
                   documentation of nearest says so, and why, with an
                   example that must not compile, which `cargo test`
                   checks; a new store
                   gets the key type of the Store that made it, and its
                   log, its store list and its bucket files are written
                   with that key type; open fails with
                   Error::WrongKeyType, which holds the key type of the
                   store and the one it was opened with, and changes
                   nothing, when the list and the log of the folder
                   both name another key type than K, or the one of the
                   two that is there does; when only one of two does,
                   that file is refused with its own error;
                   several open buckets in memory, each owning a part of
                   the key space, and a key goes to the one that owns it;
                   full buckets as files in the folder, found through the
                   range index; the range a full bucket owned is split at
                   the median of its keys, up to a limit of open buckets;
                   the open buckets are kept in an OpenBuckets of
                   pli-engine, which sends a key to its owner and splits
                   a range: the store has no code of its own for that;
                   a key put again returns its newest value; a delete is
                   an entry like a put, and get and scan leave out a key
                   whose newest entry is a delete; scan returns
                   the entries of a key range, sorted by key, one per key;
                   Counts: the bucket files read by get, by scan and by
                   nearest, the
                   bucket files on disk, the log records that open
                   applied, and the times the log was written to and
                   forced to disk for a write; a put or a delete adds its record to the log,
                   the file `store-log`, before it changes the store in
                   memory, and with the option sync_writes it forces the
                   log to disk before it returns, refuses every write
                   after a forcing that failed, and at open forces the
                   folder to disk and makes a save point when the log
                   held a record; a save point writes the open buckets, forces
                   the bucket files written since the last one, the store
                   list and, except on Windows, the folder to disk, and
                   starts the log again, empty; close is a save point, and
                   the store makes one when the log has grown past a
                   limit; a dropped store makes none; open loads the list,
                   reads the log, as a log of keys of the type K, which
                   it writes
                   in version 2, fails with Error::UnusableBucketFile,
                   which names the file, when a bucket file the list
                   names has a key type other than K, for which it
                   reads only the start of each file, removes the bucket files that the list
                   does not name and the leftover temporary files, the
                   names `store-list.tmp` and `bucket-000001.tmp`, and no
                   other file, and applies the records of the log that
                   are not below the list's next sequence number; before
                   all of that, open takes the lock on the folder, an
                   exclusive lock of the operating system on the file
                   `lock`, with File::try_lock of the standard library,
                   and fails at once with Error::InUse when a store is
                   open on the folder, in this program or in another; the
                   lock is released by close, by a drop and by the end of
                   the program; the file `lock` holds no data and is
                   never removed; open_existing and open_existing_with
                   open a store only if it is there, a folder with a list,
                   a log or a bucket file, and fail with Error::NoStore
                   otherwise, with nothing created; Stats, from stats:
                   the bucket files, the bytes of the files in the
                   folder, the open buckets, the entries that wait in
                   memory, the size of the log and the next sequence
                   number; put and delete take &self, and Store is Send
                   and Sync: any number of threads may write; a write
                   gets into the line of the store, and one thread at a
                   time takes every write that waits there, adds their
                   records to the log with one write to the file, forces
                   the log to disk once with sync_writes, applies them
                   in their order under the writer lock, and hands each
                   thread its own result; a group holds no more writes
                   for one open bucket than the bucket has room for, and
                   when its write to the log fails, each of its records
                   is added again alone; a get, a scan or a nearest copies what it needs from memory
                   under the lock of the state and reads the bucket files
                   without a lock, so it gives the store of one moment;
                   the section on threads in the documentation of Store
                   says what a caller can rely on; the
                   names of the files and their temporary names are listed
                   at the top of the file
    check.rs       check: reads the list, every bucket file and the log
                   of a folder, without opening the store, and returns a
                   list of Problem: a checksum that does not match, a
                   file that is cut short, a bucket file the list names
                   that is missing, a bucket file with a key outside the
                   range the list gives for it, a log with a damaged end,
                   bucket files with no list whose entries the log does
                   not hold, a file that is unusable for another reason,
                   a bucket file or a log with another key type than
                   the list names among them; KeyOutsideRange holds the
                   key and the two ends of the range as text, as
                   Key::to_text gives them, and prints a control
                   character of a text key as its escape, so a problem
                   is one line; check reads a store of any
                   key type: it finds the key type as key_type does, u64
                   when neither the list nor the log tells one, and
                   reads every file as one of that key type; it changes
                   nothing in the folder, takes the lock when the file
                   `lock` is there, and fails with Error::InUse on an
                   open store and Error::NoStore on a folder with none;
                   key_type: the KeyType of the store in a folder, read
                   from the list, of which only the start is judged and
                   not the checksum, from the log when the
                   folder has no list, u64 for a list or a log of a
                   version that names no key type; it changes nothing
                   and takes no lock, and fails with Error::NoStore on
                   a folder with no store and with the error of a list
                   or a log it cannot read
    store_list.rs  the store list, the file `store-list` in the folder,
                   written at a save point:
                   StoreList<K> for any key type K, a plain StoreList
                   being one of u64 keys: the key type of the store,
                   every bucket file with its id and its key range, an
                   Interval<K>, the starts of the open buckets as
                   OpenBuckets::starts gives them, the next bucket id and
                   the next sequence number; the file format, version 3,
                   with the key type in the byte after the version and
                   keys in the bytes Key::write_to writes, is described
                   at the top of the file; version 2, with no key type
                   and with owned ranges in place of starts, and version
                   1, with no owned ranges either, are still read, as
                   lists of u64 keys, and their owned ranges become
                   starts; the list is read with the key type it is
                   expected to have, and read_store_list_key_type reads
                   the file, judges only its start and returns its key type; StoreListError, with WrongKeyType,
                   UnknownKeyType and BadKey for a list of another key
                   type, of an unknown one, and with a key whose bytes
                   cannot be read; the
                   list is written as `store-list.tmp`, forced to disk,
                   closed and renamed to `store-list`
    options.rs     Options: the bucket capacity, the highest number of
                   open buckets, the size of the log past which the
                   store makes a save point, and sync_writes, whether a
                   put or a delete forces the log to disk before it
                   returns, with a table of what each setting survives
    error.rs       Error, the error type of every Store function and of
                   check; WrongKeyType for a store that is opened with
                   another key type than its own
  tests/
    store.rs       integration test of the public API
    store_flush.rs full buckets become files, and the keys are still found
    store_update.rs  a key put again: the newest value comes back, wherever
                   the old and the new one are
    store_scan.rs  scan a key range: sorted, one entry per key with its
                   newest value, from memory and from bucket files
    store_reopen.rs  a closed store is opened again with its data, and so
                   is a dropped one; a folder with bucket files and
                   neither a list nor a log, a damaged list and a missing
                   bucket file are refused
    store_routing.rs  several open buckets: a key goes to the bucket that
                   owns it, before and after a reopen; one open bucket
                   fills as before; the counts of bucket files read
    store_delete.rs  a deleted key is gone from get and scan, wherever its
                   entries are, and after a reopen; a put brings it back
    store_leftovers.rs  a folder with leftover temporary files of a bucket
                   file and of the list opens, the leftovers are gone and
                   every other file is untouched
    store_recovery.rs  a store dropped without a close is opened again
                   with every confirmed write, before and after its first
                   save point; ids and sequence numbers go on; the save
                   points the store makes by itself; a log with a wrong
                   marker or an unknown version and bucket files with
                   neither a list nor a log are refused, and nothing is
                   changed; a list with no log opens; a half-written last
                   record is left out; the count of log records applied
    store_sync_writes.rs  the option to force writes to disk, under both
                   settings: the same data, also after a drop, and the
                   count of the times the log was forced to disk for a
                   write, 0 with the option off and the number of writes
                   with it on
    store_lock.rs  one program per store folder: a second open of an open
                   folder fails at once with Error::InUse and changes
                   nothing, until the first store is closed or dropped;
                   the lock is taken before the folder is read; the file
                   `lock` is empty and stays; two folders open at once;
                   the test program is started a second time, holds a
                   store open and is killed: the folder is in use, and
                   opens after that
    store_threads.rs  one store used by several threads: Store is Send
                   and Sync; one thread writes puts and deletes, with
                   flushes, splits and save points, with and without
                   sync_writes, while three read; every scan is the
                   store after some number of the writes, and that number
                   never goes down; a store in an Arc
    store_writers.rs  one store written by several threads at once: four
                   threads put and delete, with flushes, splits and save
                   points, with and without sync_writes, while one
                   reads; the writes of one thread keep their order,
                   every write gets its own sequence number, the log is
                   written to and forced to disk at most once for each
                   write, and a dropped store gives the same back; with
                   one thread the log is written to once for each write
    store_check.rs the check of a folder: a sound store, closed or
                   dropped, has no problem; every kind of damage is
                   reported, a closed store whose list is missing
                   included; nothing in the folder is changed; a folder
                   with no store and a store in use are errors; with
                   a list of another key type than u64, the bucket
                   files and the log are reported as unusable, and the
                   store does not open
```

The `columnar` crate has the same shape:

```
columnar/
  Cargo.toml
  src/
    lib.rs         declares the modules and the public API; it gives out
                   ColumnType and LogError of pli-engine too
    value.rs       Value, the value of one column of one row: Int with
                   an i64, Float with an f64, Text with a String, or
                   Missing; column_type gives the type of column it
                   goes into, and None for Missing; Row, a row of an
                   answer: number, its row number, and values
    aggregate.rs   Aggregate, what is computed over the rows a query
                   selects: Count, the number of rows, CountOf with
                   the name of a column, the number of rows with a
                   value in it, and Sum, Min, Max and Avg, each with
                   the name of a column; over, used inside the crate
                   only, computes one over the rows of an answer, in
                   their order: a missing value is left out; Count
                   and CountOf give an Int; Sum gives an Int for an
                   int column, from an exact sum in an i128, and
                   Error::SumTooLarge when it does not fit an i64,
                   and a Float for a float column, added in the order
                   of the rows; Min and Max give a value of the
                   column, a text compared by its bytes, and of
                   values that compare as equal the first; Avg gives
                   a Float, for an int column from the exact sum;
                   Sum, Min, Max and Avg over no value give Missing;
                   a float sum that is "not a number" is always
                   f64::NAN
    options.rs     Options, the settings of a table: bucket_rows, the
                   number of rows of a bucket, 1000 by default,
                   max_open_buckets, the highest number of open buckets
                   of a projection, 16 by default, max_log_bytes, the
                   size of the log past which the table makes a save
                   point by itself, 64 MiB by default, and sync_writes,
                   whether an insert or a delete forces the log to
                   disk before it returns, off by default
    row_bytes.rs   a row as bytes, the value of a record of the table's
                   log, used inside the crate only: the values of all
                   columns of the table in their order, each one byte,
                   0 for a missing value or the number of its column
                   type, and then the value, an i64, the bits of an
                   f64, or the length and the bytes of a text; the
                   form is described at the top of the file;
                   row_to_bytes and row_from_bytes, which reads the
                   bytes with the description; row_record, the record
                   of a row, a put with the row number as its key and
                   the sequence number 0, row_number_of and
                   row_of_record, which gives no row for a delete;
                   delete_record, the record of the delete of a row,
                   a delete with the row number as its key and the
                   sequence number 0; LogRecordError, public, why a
                   put record is not a row of the table: Truncated,
                   TooLong, WrongType and NotUtf8 with the name of the
                   column, and Row with a RowError for a row the table
                   does not take
    deleted_rows.rs  the file deleted-rows, the row numbers of the
                   deleted rows of a table, used inside the crate
                   only: the marker PLIDELET, the format version 1,
                   the number of rows, the row numbers in ascending
                   order, and a CRC-32 of every byte before it, with
                   every number little-endian; the format is described
                   at the top of the file; write_deleted_rows writes
                   it under the temporary name deleted-rows.tmp,
                   forces it to disk and renames it, and
                   read_deleted_rows reads it, with no rows for a
                   folder without the file; DeletedRowsError, public,
                   with BadMarker, UnknownVersion, ChecksumMismatch,
                   Truncated, and NotAscending for row numbers that
                   are not in ascending order
    projection_rows.rs  ProjectionRows, the rows of one projection, used
                   inside the crate only: an OpenBuckets and an
                   IntervalIndex of the engine, of the key type of the
                   indexed column, i64 for int, FloatKey for float and
                   String for text, chosen from the description; an
                   entry has the indexed value as its key, the row
                   number as its sequence number, and the other columns
                   of the projection as bytes, in a form that is only
                   in memory and is described at the top of the file;
                   add puts a row into the open bucket that owns its
                   indexed value; write_full writes every full bucket
                   as one column file, columns- and a number of six
                   digits, with the row numbers and every column of the
                   projection, the rows in the order of their indexed
                   value and then of their row numbers, puts the lowest
                   and the highest indexed value of the file into the
                   range index, and splits the range of the bucket with
                   OpenBuckets::take_and_split; it also keeps the
                   range of every file by the number of the file, and
                   the lowest and the highest indexed value of all
                   files; write_open, for a close, writes every open
                   bucket that holds rows as a column file in the same
                   way, full or not, and splits no range; list gives
                   what the table's list holds of the projection, and
                   from_list makes the projection again from it, with
                   its files in the range index and empty open buckets
                   with the same starts, reading no file;
                   column_file_number reads the number from the name
                   of a column file; rows reads every row,
                   from the column files and from the open buckets,
                   sorted the same way; select takes an Asked, the
                   two ends of a range, the conditions of a query,
                   each with the position of its column in the
                   projection, and the wanted positions, and gives
                   the rows whose indexed value is in the range and
                   that pass every condition, with the columns at
                   the wanted positions of the projection: a range
                   whose low end is above its high end opens no file;
                   the range index is asked for the files whose range
                   overlaps the range, with an open end asked as the
                   lowest or the highest value of all files, and a
                   file that only touches an end that is not included
                   is left out; of a file the indexed column is read
                   first, the columns of the conditions only when a
                   row of the file is in the range, and the row
                   numbers and the wanted columns only when a row of
                   the file is in the range and passes every
                   condition; the rows of the open buckets that are
                   in the range and pass every condition are added,
                   and all are sorted the same way; rows and select
                   take the row numbers of the deleted rows of the
                   table and leave a row with such a number out, from
                   a column file and from an open bucket, and of a
                   file whose rows in the range are all deleted no
                   wanted column is read; SelectCounts, the
                   files select opened and the bytes it read
    query.rs       Query, a query on one projection: new takes the name
                   of the indexed column and asks for every row with
                   all columns of the projection; low and high set an
                   end of the range of the indexed value, each an End:
                   Open, Included with a value or NotIncluded with a
                   value; columns names the columns of the answer;
                   condition takes the name of a column, a Comparison
                   and a Value and adds a condition, and a query may
                   have any number of them; Comparison, with Equal,
                   Less, LessOrEqual, Greater and GreaterOrEqual;
                   Condition, used inside the crate only, whose
                   passes says whether a value of a row passes: an
                   int and a float are compared by value, with -0.0
                   equal to 0.0, and a text by its bytes, and a
                   missing value passes no condition
    description.rs the description of a table: TableColumn, a name and a
                   ColumnType; Projection, a name, the names of its
                   columns and the name of its indexed column;
                   Description, the columns in a fixed order and the
                   projections, made with Description::new, which checks
                   the rules listed at the top of the file and returns a
                   DescriptionError that names the rule and the name
                   that breaks it: NoColumns, NoProjections, BadName,
                   DuplicateColumn, DuplicateProjection, UnknownColumn,
                   ColumnInNoProjection, ColumnInSeveralProjections and
                   IndexedColumnNotInProjection; MAX_NAME_LEN, the 64
                   characters of a name
    description_file.rs  the file table-description: the marker
                   PLITABLE, the format version 1, the columns, the
                   projections and a CRC-32 of every byte before it,
                   with every number little-endian and every name as
                   its length and its bytes in UTF-8; the format is
                   described at the top of the file; it is written
                   under the temporary name table-description.tmp and
                   renamed; DescriptionFileError, with BadMarker,
                   UnknownVersion, ChecksumMismatch, Truncated,
                   UnknownColumnType, NotUtf8 and BadDescription for a
                   content that breaks a rule of a description
    table_list.rs  the file table-list, the table's list: the marker
                   PLITLIST, the format version 1, the next row number,
                   the number of the next column file, and for every
                   projection, in the order of the description, its
                   column files, each with its number and its lowest
                   and highest indexed value, and the starts of its
                   open buckets, and a CRC-32 of every byte before it,
                   with every number little-endian and every key as
                   the bytes Key::write_to writes; the format is
                   described at the top of the file; TableList, with a
                   ProjectionList for every projection, Int, Float or
                   Text with a KeyedList of that key type, used inside
                   the crate only; it is written under the temporary
                   name table-list.tmp, forced to disk and renamed,
                   and read with the description, which gives the key
                   type of every projection; TableListError, with
                   BadMarker, UnknownVersion, ChecksumMismatch,
                   Truncated and BadKey, and for a content that does
                   not fit the description or cannot be the state of a
                   table ProjectionCount, ZeroNextRow, ZeroNextFile,
                   BadFileNumber, FileNamedTwice, LowAboveHigh and
                   StartsNotAscending
    error.rs       Error, the one error type of every function of Table,
                   with a message of one line for each kind: Io, InUse,
                   NoTable, TableExists, FolderNotEmpty,
                   DescriptionFile, TableList for a list that cannot
                   be used, DeletedRows with a DeletedRowsError for a
                   file of deleted rows that cannot be used,
                   MissingColumnFile with the name of a
                   column file the list names and the folder does not
                   have, ZeroBucketRows, ZeroMaxOpenBuckets,
                   ZeroMaxLogBytes, Log with the LogError of the engine
                   for a log that cannot be used, LogRecord for a put
                   record of the log that is not a row, with its row
                   number and a LogRecordError, LogNotForced for an
                   insert or a delete after a forcing of the log that
                   failed,
                   Row for a refused row, RowOfList for a refused row
                   of a list, with its place in the list, 1 for the
                   first, UnknownProjection, ColumnFile, Query for
                   a query that select, delete or aggregate refuses,
                   Aggregate for a list of what to compute that
                   aggregate refuses, and SumTooLarge with the name
                   of an int column whose sum does not fit an i64;
                   AggregateError, what is wrong with a refused list:
                   Empty, UnknownColumn, OtherProjection for a column
                   of another projection than that of the query,
                   with both projections, and Text for a sum or an
                   average of a text column, with which of the two
                   and the column; RowError,
                   what is wrong with a refused row: WrongCount,
                   WrongType, MissingIndexed and NotANumber, the last
                   three with the name of the column; QueryError, what
                   is wrong with a refused query: UnknownColumn,
                   NotIndexed for a first column that is not the
                   indexed column of a projection, with the projection
                   it is in and the indexed column of that,
                   OtherProjection for a named column of another
                   projection, with both projections, WrongEndType,
                   MissingEnd and NotANumberEnd for an end of the
                   range, each with RangeEnd, Low or High, and for a
                   condition, each with the name of its column,
                   UnknownConditionColumn for a column the table does
                   not have, ConditionOtherProjection for a column of
                   another projection, with both projections,
                   WrongConditionType for a value of another type
                   than the column, and MissingCondition and
                   NotANumberCondition for a value that is Missing or
                   "not a number"
    table.rs       Table: create makes a table on a folder that is empty
                   or missing from a Description and writes the
                   description file; open opens the table of a folder
                   and creates nothing; create_with and open_with take
                   Options and refuse a 0 in bucket_rows,
                   max_open_buckets or max_log_bytes; description gives
                   the description back; insert checks one row, gives
                   it the next row number, from 1 on, adds it to every
                   projection and then writes the buckets it filled;
                   insert_rows checks every row of a list before it
                   inserts the first; rows_of gives every row of a
                   projection by its name; select takes a Query,
                   checks it against the description, refuses it with
                   a QueryError before any file is read, and gives the
                   rows of the range that pass every condition of the
                   query from the ProjectionRows of the projection,
                   each with its row number and the values
                   of the named columns in the order they were named,
                   or of all columns of the projection, sorted by the
                   indexed value and then by the row number; counts
                   gives Counts, with column_files, the column files
                   on disk, files_read_by_select, the column files
                   select and aggregate opened since the table was
                   opened, and column_bytes_read_by_select, the bytes
                   they read from them, rows_from_log, the rows open put back
                   from the log, and deleted_rows, the rows that are
                   deleted; delete_rows takes a list of row numbers,
                   puts those that are the number of a row, from 1 to
                   below the next row number, and are not deleted yet
                   onto the list of deleted rows, and returns how
                   many that were; delete takes a Query, checks it as
                   select does, finds the row numbers of the rows of
                   its range that pass its conditions with no column
                   but the indexed one and those of the conditions,
                   which the counts of select leave out, and deletes
                   them the
                   same way; aggregate takes a Query and a list of
                   Aggregate, checks the query as select does and
                   the list against the description, refuses the
                   list with an AggregateError before any file is
                   read, selects the rows of the query with the
                   columns the list names, each once, and no other,
                   so a Count alone reads the indexed column and the
                   row numbers, and gives one Value for each
                   Aggregate, in the order of the list, as
                   aggregate.rs computes it; what it reads is in the
                   counts of select; rows_of, select and aggregate
                   leave the deleted rows out; a delete adds one delete record for each
                   deleted row, as row_bytes.rs makes it, to the log
                   before it returns, all records of a call with one
                   write, forces the log to disk with sync_writes,
                   and makes a save point when the write took the log
                   past max_log_bytes; a call that deletes nothing
                   writes nothing; a delete changes no column file;
                   every
                   function takes &self, and the state, the next row
                   number, the number of the next column file, the
                   ProjectionRows of every projection, the counts
                   of select and the row numbers of the deleted rows,
                   is behind one
                   Mutex; the log of the table, the file log, a
                   LogWriter of the engine with u64 keys, is behind a
                   second Mutex, which is taken only while the first
                   is held; insert adds the record of its row, as
                   row_bytes.rs makes it, to the log before the row
                   goes into any projection, and insert_rows adds the
                   records of all its rows with one write; with
                   sync_writes the log is then forced to disk, and
                   after a forcing that failed the row is in the
                   table and every later insert and delete fails with
                   Error::LogNotForced, until the table is opened
                   again; a save point writes every
                   open bucket that holds rows as a column file,
                   forces the column files written since the last
                   save point to disk, writes the row numbers of the
                   deleted rows as the file deleted-rows, as
                   deleted_rows.rs has it, then writes the table's
                   list,
                   forces it and the folder to disk, and starts the
                   log again, empty; close makes one, and insert,
                   insert_rows, delete_rows and delete make one after
                   the write that takes
                   the log past max_log_bytes; open reads the
                   list with the description and has the table as it
                   was at its last save point, every row in every
                   projection, the
                   open buckets with the same starts, and the next
                   row number and file number; a folder with no list
                   is an empty table; open fails and changes nothing
                   on a list that cannot be used, on a column file
                   the list names that is not in the folder, on a
                   file deleted-rows that cannot be used, on a log
                   with a wrong marker, an unknown version or another
                   key type than u64, and on a put record of the log
                   that is not a row of the description; then it
                   removes what a crash left: a regular file with
                   exactly the name table-list.tmp, deleted-rows.tmp
                   or
                   table-description.tmp or the name of a column file
                   with .tmp, and a column file the list does not
                   name; then it puts every row of the log into every
                   projection, with the row number of its record, as
                   an insert does, a record below the next row number
                   of the list left out, and the next row number is
                   one above the highest there is; the deleted rows
                   are those of the file deleted-rows, none for a
                   folder without it, and those of the delete records
                   of the log, and the next row number is above
                   every one of them, so no row number is given
                   twice; a damaged or
                   half-written end of the log is left out and cut
                   off; with sync_writes open forces the folder to
                   disk, and when the log held records it makes a
                   save point before the table takes a row, because
                   the records of the table before may not be on
                   disk; create forces the folder to disk and the
                   folder above every folder it made; when a full bucket cannot be
                   written, insert fails, the row and the bucket stay
                   in memory, and the next insert writes it first;
                   insert_rows puts its list into a copy of the state
                   when the list can fill a bucket, and adds its
                   records to the log when the column files are
                   written, so that a failed
                   write leaves none of the list in the table or in
                   the log and
                   none of its column files in the folder; the lock on
                   the folder, an exclusive lock of the operating system
                   on the empty file lock, taken with File::try_lock and
                   held from create or open until the table is closed or
                   dropped; the folder and the lock are described at the
                   top of the file
  tests/
    table.rs       integration test of the public API: a table is made,
                   closed and opened with its description; a second open
                   of an open folder fails with Error::InUse until the
                   table is closed or dropped; a folder with no table is
                   not opened, and one with a table is not made again; a
                   description that breaks a rule is refused; rows are
                   inserted, one and a list, and read back from every
                   projection; a refused row changes nothing; a table
                   that is closed is opened with its rows, one that is
                   dropped without a close opens with the rows of its
                   log too, and a changed list is refused; a range query
                   gives
                   the rows of a range with the named columns, and a
                   refused query its message; a table with a small
                   log limit, without and with sync_writes, is dropped
                   without a close and opened with every row; a log
                   limit of 0, a log with a wrong marker and a log
                   with a record that is not a row are refused; rows
                   are deleted by their row numbers and by a query,
                   from every projection, stay deleted after a drop
                   without a close and after a close, a row that
                   equals a deleted one gets a new row number, and a
                   changed file of deleted rows is refused
```

The `bench` crate is a library and a program. The library has the public
function `run` and the types it takes and returns, and the public function
`program`, which is the program behind its command line: it takes the
arguments and two writers, for the standard output and the error output,
and returns the exit code, 0, 2 for a command line that is refused and 1
for a run that failed or an output that cannot be written. So `pli-e2e` runs the program without starting it:

```
bench/
  Cargo.toml
  src/
    lib.rs         declares the modules and the public API
    main.rs        the program pli-bench: hands the command line and the
                   two outputs to program and ends with its exit code
    program.rs     program, public: reads the configuration from the
                   command line, the options --sync-writes, --deletes,
                   --writers, --readers, --key-type, --nearest and
                   --nearest-k too, refuses a wrong value, a missing or
                   unknown key type with a line that lists the four
                   names, a --nearest-k of 0 and a --nearest above 0
                   with text keys, calls run, prints the report and
                   returns the exit code, 1 with a line on the error
                   output when the report cannot be written; and the
                   usage text
    config.rs      Config, the configuration of one run, with check, which
                   refuses more deletes than keys, no writer thread,
                   more than MAX_THREADS threads, the key type float
                   when the run can make a key of 2^53 or more, a
                   nearest search for 0 keys, and nearest searches on
                   text keys; nearest_searches, the number of nearest
                   searches of a run: the number asked for, and without
                   one 100 on number keys and 0 on text keys; and
                   Pattern, the three load patterns: sequential, random,
                   drifting
    keys.rs        keys, public: the keys of each pattern for a seed, each
                   key once, as u64 numbers; pli-compare loads the same
                   keys with it; and the highest key a pattern can give
                   for a number of keys
    key_type.rs    the one place where a key is made of a number of a
                   pattern: a rule for each of the four key types, u64,
                   i64, float and text, each with a comment that says
                   why it keeps the order of the numbers, and the limit
                   of the float rule, 2^53
    rng.rs         the generator of the random numbers (SplitMix64)
    workload.rs    run: open a store of the key type of the Config on a
                   folder, every number of the pattern turned into a key
                   by the rule of the type, put the keys, from one
                   thread or from several, delete the keys chosen from
                   the seed, close, reopen, run the lookups, from several
                   threads beside one thread that puts new keys above
                   the others when readers are asked for, run the scans,
                   run the nearest searches on a store of number keys,
                   in one thread, each for a key chosen from the seed
                   between the lowest and the highest key that was put,
                   close, and count the files and the bytes in the
                   folder, the empty log of the store among them, the
                   lookups found and not found, the bucket files a
                   lookup and a scan read, on average, the times the
                   store wrote to its log and forced it to disk, which is
                   0 without sync_writes in the Config, the size of the
                   log before the last close, the entries the reopen
                   recovered, the keys the nearest searches found and
                   the bucket files one of them read, on average
    report.rs      Report: the exact counts and the timings of a run, and
                   the table it is printed as, with the key type and the
                   two numbers of the nearest searches among the
                   settings, where a count that depends on timing
                   with several writers has the kind "by timing"
    error.rs       Error, the error type of run: a wrong configuration,
                   a folder that is not empty, the folder, the store
  tests/
    run.rs         integration test of the public API: a run, its counts
                   and its table, without and with sync_writes, with
                   deletes, with four writers, with four readers and
                   with all of them together; a wrong value is refused
                   by run and by the program itself, which is also run
                   with the new options, with each key type and with
                   --nearest and --nearest-k, whose rows are checked;
                   the public key generator gives the keys a run puts
```

The `cli` crate is a library and a program too. The library has one public
function, `run`, which takes the arguments and two writers, for the standard
output and the error output, runs the command and returns the exit code: 0,
1 for a `get` of a key that is not there and for a `check` of a damaged
store, 2 for an error.

```
cli/
  Cargo.toml
  src/
    lib.rs         run, the one public function, and the usage text that
                   --help prints, with the option --key-type, the four
                   key types and how a key of each is written, and the
                   command nearest with the three key types it is for;
                   --version; an argument that is not valid UTF-8 text
                   is an error
    main.rs        the program pli: calls run with the command line, the
                   standard output and the error output, and ends with
                   the exit code it returns
    args.rs        Command, what the command line asks for, with Work,
                   the work of a command on a store, and parse, which
                   reads it by hand: the command, the folder, the keys,
                   the value, the count of nearest, a whole number from
                   0 up, the options --key-type with the name of a
                   key type, --hex, --help and --version, and `--`,
                   after which nothing is an option; a key is kept as
                   the text of the command line, and an argument with
                   one `-` at its start, such as -5, is a key; an error
                   is a message of one line, the one of --key-type
                   without a name or with an unknown name lists the
                   four names, and the one of a count that is not a
                   whole number names the text
    command.rs     execute: finds the key type of the store in the
                   folder with pli_local::key_type, refuses a --key-type
                   that names another one before anything is touched,
                   and does the work on a Store of that key type; put,
                   get, delete, scan and stats read their keys with
                   Key::from_text, open the store, do their work and
                   close it; put and delete with Store::open, which
                   makes a store, of the key type --key-type names or
                   of u64 keys, the others with Store::open_existing,
                   which never does; scan prints a key as Key::to_text
                   gives it, with a tab, a line feed, a carriage return
                   and a backslash of a text key as \t, \n, \r and \\;
                   nearest reads its key the same way, opens the store
                   with Store::open_existing, calls Store::nearest with
                   the count and prints the keys in the order it gives
                   them, each on a line as scan prints it, on a store of
                   u64, i64 or float keys; on a store of text keys it is
                   an error that names the key type, and the store is
                   not opened;
                   stats prints the key type as its first line; check
                   calls the check of pli-local and prints its problems
                   and a last line that says whether the store is sound
    hex.rs         bytes as hexadecimal digits, and back
  tests/
    program.rs     the real program run as a process: a put and a get in
                   two separate runs, a missing key and its exit code,
                   errors and their exit code, --help and --version, on
                   Unix an argument that is not valid UTF-8, and a store
                   made with --key-type i64, where -5 is a key; --help
                   names the command nearest
```

The `compare` crate is a library and a program as well. The library has one
public function, `run`, which takes the arguments and two writers, for the
standard output and the error output, does the run and returns the exit
code: 0, 1 for a store that was left out or a run that failed, 2 for a
wrong command line. It also has the public trait `KvStore` and the stores
behind it: the three that are compared, `PliStore`, `MemoryStore` and
`RedbStore`, and `FaultyStore`, which answers wrongly on purpose, for
testing the check. With the feature `rocksdb` there is a fourth store that
is compared, `RocksdbStore`.

### The feature `rocksdb`

RocksDB is a large C++ program that the crate `rocksdb` compiles from
source, which takes minutes. So `pli-compare` has a Cargo feature,
`rocksdb`, that is off by default, with an optional dependency on that
crate, whose default features are off: no compression library is needed.
The build needs a C++ compiler and the Clang library; the factory's
container has both.

- With the feature off, which is what `cargo build`, `cargo clippy` and
  `cargo test` of the workspace and every job of the workflow CI use,
  RocksDB is not compiled, and `src/rocksdb.rs` is not part of the crate. The store name
  `rocksdb` is refused with one line that says the program was built
  without RocksDB and how to build it with it, and the exit code 2.
- With the feature on, `rocksdb` is a store like the others: it is in the
  list of names and in the default list, after `redb`, and the usage text
  says so. The tests every adapter must pass run for it, and so does the
  check that the stores agree.
- `pli-e2e` has a feature `rocksdb` that turns on the one of `pli-compare`.
  With it the small runs of `e2e/tests/compare.rs` have four stores.
- Code and tests that differ between the two are marked with
  `#[cfg(feature = "rocksdb")]` or `#[cfg(not(feature = "rocksdb"))]`. A
  test that needs RocksDB has the first; no test is skipped at run time.
- RocksDB is only required to build on Linux. These are run with the
  feature on, in the factory's container, and in a release build by the
  workflow `Compare` on a pull request that changes `compare/`:

```
cargo clippy -p pli-compare --features rocksdb --all-targets -- -D warnings
cargo test -p pli-compare --features rocksdb
cargo test -p pli-e2e --features rocksdb
```

By default each store runs in a process of its own: `run` starts the
program of the caller again once for each store, and that process hands its
result back in a plain text file, written and read by `outcome.rs`. So the
bytes written and the most memory used, which Linux counts for a whole
process, are those of one store. With `--in-process` among the arguments
`run` runs every store in the one process, and those two are not measured.

```
compare/
  Cargo.toml
  src/
    lib.rs         run, the public function: reads the command line and
                   runs the check and then the workload against each
                   store, each on a new store, in two new folders, in the
                   folder that was named or in a temporary one that is
                   removed; by default it starts the program again for
                   each store, with the options of the one store after
                   the command line, and reads its result file; with
                   --in-process it runs every store itself; with
                   --result-file it is the process of one store, and
                   writes the result and prints nothing; prints the
                   workload, the settings of every store, the difference
                   of each store that was left out, the table, the kinds
                   of its columns, and the result when a store was left
                   out or failed, which is also the exit code 1; the
                   usage text that --help prints; an error is one line
    main.rs        the program pli-compare: calls run with the command
                   line, the standard output and the error output, and
                   ends with the exit code it returns
    args.rs        Config, the configuration of one run with its defaults,
                   whose list of stores has rocksdb with the feature
                   rocksdb, and the message for that name without it,
                   and parse, which reads the command line by hand: the
                   options --stores, --check-keys, --keys, --pattern, --seed,
                   --value-size, --lookups, --scans, --scan-widths,
                   --bucket-capacity, --open-buckets, --folder,
                   --in-process, which has no value, --result-file, which
                   needs one store and a folder, and --help; a wrong
                   option, a wrong value and an unknown
                   store name are refused with a message of one line
    store.rs       KvStore, the one public trait every store is used
                   through: name, settings, open, put, get, scan, close;
                   the names of the stores, and the store of a name;
                   rocksdb is among them with the feature rocksdb only
    pli.rs         PliStore: the adapter for pli_local::Store, with the
                   bucket capacity and the number of open buckets given
    memory.rs      MemoryStore: the adapter for a BTreeMap, which ignores
                   the folder and keeps its entries across a close
    redb.rs        RedbStore: the adapter for redb, a B-tree store from
                   outside: one table from a u64 key to a value of bytes,
                   in the file store.redb in the store's folder; each put
                   is its own write transaction, committed with the
                   setting of redb that does not force it to disk, and
                   close makes everything durable; a put is lost if the
                   program ends without close, which is weaker than pli;
                   its settings text says this and gives the version of
                   redb, which a test compares with Cargo.lock
    rocksdb.rs     RocksdbStore: the adapter for RocksDB, an LSM tree
                   written in C++; part of the crate with the feature
                   rocksdb only; the default options of RocksDB, with the
                   database created when it is missing and compression
                   off; a key is stored as its 8 bytes with the highest
                   byte first; the log of RocksDB is on and no write is
                   forced to disk; a scan is an iterator from the low key
                   to the high key, both included; its settings text
                   lists these choices and the version of RocksDB, which
                   a test compares with Cargo.lock; its tests also find a
                   put in the .log file before the close, and count with
                   RocksDB's statistics that every write is logged and
                   none is forced to disk
    faulty.rs      FaultyStore, the store named faulty: the plain map
                   with a wrong value for the first key that is put, in
                   a lookup and in a scan; for testing the check
    check.rs       Check, the workload of the check, worked out from the
                   seed and --check-keys: puts, puts again to every third
                   key with other values, lookups of keys that are there
                   and of keys that are not, scans, some of an empty
                   range; run: open, the puts, the lookups and the scans,
                   close, open again, the lookups and the scans once
                   more, every answer compared with that of a BTreeMap
                   with the same puts; Difference, the first answer that
                   differs, where the check stops: the store, the
                   operation, the key or the range and both answers,
                   shortened when they are long
    workload.rs    Workload: the keys of pli-bench for the pattern, the
                   value of a key, worked out from the key and the seed,
                   the lookups, half for keys that were put and half for
                   keys that were not, and the scans of each width; run:
                   open, put the keys, close, open again, the lookups,
                   each answer checked against its value, the scans,
                   close, with the counts and the timings of one store,
                   every lookup and every scan timed on its own as well,
                   and the times given as spreads,
                   the bytes on disk, and the bytes written during the
                   puts and the close after them and the most memory, as
                   the Meter it is given counts them
    system.rs      what a run cost, asked from the system: the bytes on
                   disk, the sizes of all files in a folder, each file
                   asked for its own size; the bytes this process wrote,
                   the line wchar of /proc/self/io, and the most memory
                   it used, the line VmHWM of /proc/self/status, both
                   read from text and both nothing on a system other than
                   Linux or when the file cannot be read; Meter, which
                   asks the system or measures nothing
    spread.rs      Spread, how the times of one kind of operation are
                   spread: how many were measured, the median, the time
                   that 99 in 100 are at or below, and the longest; the
                   rule for picking a value from the sorted times, which
                   is always one of them, and its tests on small lists
                   with known answers
    outcome.rs     Outcome, what the check and the timed run of one store
                   gave: its numbers, or that it was left out, with the
                   message; the result file, plain text with a name and a
                   value on each line, written and read back; a spread is
                   a line of four numbers, the count and three times in
                   nanoseconds
    child.rs       one store in a process of its own: starts a program,
                   waits for its end and reads the result file, which is
                   removed before and after; the reason when the program
                   cannot be started, fails, ends without a result or
                   leaves a result that cannot be read
    table.rs       Measured, the exact counts, the timings, with the
                   spreads of the times of the lookups that found their
                   key, of those that found nothing and of the scans of
                   each width, and what was
                   measured from the system for one store, Row, which is
                   those, a store that was left out or a store that
                   failed, with the reason, the table with one row for
                   each store, where a number that was not measured says
                   "not measured" and a spread of no times says "no
                   times", and the lines that say which columns
                   are timings, which are measured from the system and
                   which are exact counts
    rng.rs         the generator of the random numbers (SplitMix64)
  tests/
    adapters.rs    the tests every adapter must pass, written once over
                   KvStore and run for pli, memory and redb, and for
                   rocksdb with the feature rocksdb: put and get,
                   a put that replaces a value, a key that is not there,
                   a scan in key order with both ends included, a scan of
                   an empty range, the keys 0 and u64::MAX, a value of no
                   bytes and one of 100,000 bytes, and close and open
                   again with the data still there
    program.rs     the real program run as a process: a small run with
                   the three stores, each in a process of its own, with
                   one row for each and the bytes on disk of each equal
                   to the sizes of the files in its folder; a run where
                   the process of one store fails, which is reported as
                   failed while the others are reported, with the exit
                   code 1; a run with --in-process, where the bytes
                   written and the memory are not measured; --help, an
                   unknown store name, a wrong option and a wrong value
                   with the exit code 2, and a run with the store faulty,
                   which is left out, with the exit code 1
```

The `e2e` crate is the exception: it holds tests only, so it has no `src/`.

```
e2e/
  Cargo.toml
  tests/
    smoke.rs           end-to-end tests, one file per behaviour
    bucket.rs          the bucket as a store will use it: fill, range, lookup;
                       with u64 keys by hand, and with String keys and
                       FloatKey keys, 2000 entries each from a fixed
                       seed: the interval is checked against the lowest
                       and the highest key and every key is looked up
    bucket_file.rs     the bucket file: write, read back, refuse a damaged
                       file, with u64 keys by hand and, for each of the
                       four key types, with 200 puts and deletes from a
                       fixed seed, every entry compared; a file of text
                       keys read as u64 gives the error that names both
                       key types
    interval_index.rs  the range index: a few hundred bucket ranges, and
                       100,000 of them from a fixed seed, searches checked
                       against a direct comparison of every range; and
                       50,000 ranges each of i64 keys, of FloatKey keys
                       and of String keys from a fixed seed, checked the
                       same way; and the buckets nearest first: 30,000
                       ranges each of u64, of i64 and of FloatKey keys
                       from a fixed seed, the whole order for many keys
                       checked against every range with its distance_to,
                       sorted by distance and then by id
    store_put_get.rs   the portable store: put keys, get them back
    store_flush.rs     the portable store with a small bucket capacity:
                       10,000 keys, bucket files in the folder, every key
                       found
    store_update.rs    the portable store with keys put again and again: old
                       and new values in memory and on disk in every
                       combination, every key checked against a plain map
    store_scan.rs      the portable store with a small bucket capacity and
                       keys put again: scans of many ranges, each compared
                       with the same range of a sorted map
    store_reopen.rs    the portable store across a clean close: write,
                       close, reopen, read everything back with get and
                       scan; write more, overwrite, close, reopen again;
                       a damaged list is refused; a second test fills a
                       store with several open buckets, closes it and
                       reads the bytes of `store-list`: version 3, the
                       key type u64 and the starts; the store opens again
                       with every key; with the key type changed to text
                       and the right checksum, open fails with the error
                       for a wrong key type, check reads the folder as a
                       store of text keys and reports the bucket files and
                       the log of u64 keys, and no file of the folder has
                       changed
    bench_small.rs     the performance program at a small size: one run of
                       each load pattern, its exact counts checked against
                       values worked out in the test, the bucket files
                       with a model of the open buckets; a run with
                       --sync-writes, where the log is forced to disk
                       once for every key; a run with --deletes, whose
                       lookups found and not found are made again in
                       the test; a run with four --writers; a run with
                       four --readers, with the model closing the store
                       between the two lists of keys; a run with
                       writers, deletes and --sync-writes together; a run
                       for each of the four key types in each pattern,
                       without and with readers, where every count row
                       but the bytes on disk and the log bytes at close
                       equals the row of the u64 run, those two rows are
                       equal for i64 and float and, the log bytes with
                       readers, larger for text,
                       and the table has the row of the key type; a run
                       with --nearest and --nearest-k for each pattern
                       and each of the three number key types, through
                       program, the function behind the command line:
                       the keys found are the searches times k, the
                       files per nearest are the same for the three key
                       types and, for the sequential pattern, below the
                       bucket files; a run of text keys makes no nearest
                       search and ends with exit code 0, and one that
                       asks for some is refused with exit code 2; no
                       timing is checked
    store_routing.rs   the portable store with several open buckets:
                       100,000 evenly spread random keys, scans of a
                       hundredth of the key range; with 16 open buckets a
                       scan reads at most a quarter of the bucket files,
                       with 1 at least nine tenths; results checked
                       against a sorted map, also after a reopen
    store_delete.rs    the portable store with a small bucket capacity:
                       a few thousand puts, deletes and puts again from a
                       fixed seed, every get and several scans compared
                       with a plain map, also after a reopen
    store_leftovers.rs the portable store with leftover temporary files:
                       write, close, add temporary files that hold damaged
                       bytes, reopen; the leftovers are gone, no other
                       file is changed, and every key is read back with
                       get and scan
    store_key_type.rs  the portable store and a bucket file of another key
                       type: write, close, replace a bucket file the list
                       names with a sound one of text keys; open fails
                       with the error that names the file and both key
                       types, check reports the file, and no file of the
                       folder is changed
    store_key_types.rs the portable store with String keys, with FloatKey
                       keys and with i64 keys: a small bucket capacity and
                       four open buckets, thousands of puts, deletes and
                       puts again from a fixed seed, checked against a
                       sorted map with get for every key and scans of
                       ranges from the seed, again after a drop without a
                       close and a reopen, and again after a close and a
                       reopen; then the folder is opened as a store of u64
                       keys, which fails with Error::WrongKeyType, and no
                       file of the folder has changed
    store_nearest.rs   the portable store asked for the k nearest keys,
                       with u64 keys, with i64 keys and with FloatKey
                       keys: a small bucket capacity and four open
                       buckets, thousands of puts, deletes and puts again
                       from a fixed seed, and the whole answer of
                       nearest, keys, values and order, checked against
                       a sorted map for many keys and several values of
                       k from the seed, again after a close and a
                       reopen; a second test puts keys in ascending
                       order and checks that one search for 10 keys adds
                       fewer to files_read_by_nearest than a tenth of
                       the bucket files of the store
    log.rs             the log of the engine as a store will use it, with
                       u64 keys, with text keys and with floating-point
                       keys: add records in several writes, read them
                       back, cut the file in the middle of the last
                       record, read all but the last, add more and read
                       everything
    store_recovery.rs  the portable store across crashes: a small bucket
                       capacity and a small log limit, puts, deletes and
                       puts again from a fixed seed, checked against a
                       plain map; the store is dropped without a close and
                       opened again, and every get and several scans are
                       compared with the map; several rounds, one closed
                       cleanly, and one with the last bytes cut off the
                       log, which loses the last write and nothing else;
                       the whole scenario runs under both settings of
                       sync_writes, and the count of the times the log was
                       forced to disk is checked in each
    store_lock.rs      one program per store folder: open a store, a
                       second open of the folder is refused with the
                       error that says the store is in use, close the
                       first and open again; the same with a store that
                       is dropped and not closed; two different folders
                       open at once
    store_crash.rs     the portable store across real crashes: the test
                       program is started a second time as a child, which
                       writes to a store with a small bucket capacity and
                       a small log limit and reports each write; the
                       parent kills it, 44 times at moments from a fixed
                       seed, early, around flushes and around save points,
                       half with sync_writes on, and checks that the lock
                       is free, that the store opens and holds the
                       reported writes, with or without the one in
                       flight, and nothing else, and that it still works;
                       in every second round the store is killed again
                       while it recovers; it kills the program and not
                       the machine, so it says nothing about a power cut
    store_threads.rs   the portable store shared between threads, with
                       std::thread::scope: one thread writes puts,
                       deletes and puts again from a fixed seed, with a
                       small bucket capacity and a small log limit, and
                       four threads call get and scan in a loop; every
                       scan must be the store after some number of the
                       writes, a number that never goes down for one
                       reader; at the end the store is compared with a
                       plain map, also after a close and an open; a time
                       limit makes a deadlock a failure
    store_writers.rs   several threads write to the portable store: eight
                       threads on one store with a small bucket capacity
                       and a small log limit; each puts keys of its own,
                       and all put again and again to sixteen shared
                       keys, with values that name the thread and the
                       count; afterwards every key of every thread is
                       there with its value, and every shared key holds
                       the last value that some thread wrote to it; the
                       store is dropped without a close and opened again,
                       and holds the same; run with sync_writes off and
                       on, with a check that the log was written to and
                       forced to disk at most once for each write; a time
                       limit makes a deadlock a failure
    cli.rs             the command-line program pli, through the library
                       function of pli-cli: a whole session on a temporary
                       folder, with puts, gets, a delete, scans, a value
                       given and read with --hex, stats, and check on the
                       sound store; then one byte of a bucket file is
                       damaged, and check reports it with exit code 1;
                       and three sessions on stores made with --key-type:
                       one of text keys, one of signed whole numbers with
                       keys below zero and one of floating-point keys
                       with -inf and inf, each with puts, gets, scans in
                       the order of the key type, a delete, stats with
                       the line of the key type and check, and each with
                       a --key-type that differs from the store's and a
                       key that is not of the type, which end with exit
                       code 2, one line on the error output and no file
                       of the folder changed; the session of signed whole
                       numbers runs nearest for a key that is in the
                       store, for one that is not, with two keys at the
                       same distance, after a delete of the nearest key,
                       with a count above the number of keys, with a
                       count of 0 and with --hex, and checks every line;
                       the one of floating-point keys runs nearest too;
                       the one of text keys checks that nearest ends with
                       exit code 2, its line on the error output, and no
                       file of the folder changed
    compare.rs         the comparison program at a small size, through the
                       library function of pli-compare, with every store
                       in the one process (--in-process): one run of each
                       load pattern with this project's store, the plain
                       map and redb, with a small bucket capacity, so
                       that bucket files are written; every store passes
                       the check that the stores agree; the table has
                       three rows, every exact count is equal for the
                       three stores and equals a value worked out in the
                       test; the bytes on disk of each store equal the
                       sizes of the files in its folder, and the bytes
                       written and the memory say "not measured"; the
                       store the run left holds the keys of pli-bench,
                       and redb left its one file; no timing is checked
                       against a value: of the spreads of the times, the
                       test checks for every store that there are as many
                       times as lookups and as scans, that the median is
                       not above the time that 99 in 100 are at or below,
                       and that this time is not above the longest; with
                       the feature rocksdb of pli-e2e the runs include
                       rocksdb: four rows, with equal exact counts
    compare_agreement.rs  the stores must agree: a small run of the
                       comparison program, in one process, with this
                       project's store, the plain map and the store named
                       faulty; faulty is
                       left out, with a message that names the operation
                       and the key and shows both answers; the other two
                       are in the table with their exact counts; the
                       result says that one store was left out, and the
                       exit code is 1; a run with the three stores
                       that agree has the exit code 0
    kept_store.rs      the kept stores: each folder under data/ is copied
                       to a temporary folder, the copy is checked and
                       opened, and every key and a scan of the whole key
                       range are compared with the content written out in
                       the test; the format versions of the kept files;
                       the copy of the kept store with a log of version 1
                       is also opened, written to, dropped without a
                       close and opened again, and holds the old and the
                       new writes, with its log still of version 1 until
                       a close; the entry in .gitattributes; it never
                       writes into the repository
    kept_store_write.rs  the one test that is ignored in normal runs: it
                       wrote the folders under data/, writes only a
                       folder that is missing, and its documentation says
                       how to run it
    checksum.rs        the checksum: a CRC-32 of the test's own, computed
                       one bit at a time; for every bucket file and the
                       list of each kept store under data/, read in
                       place, and of a store written now with a few
                       thousand keys, the last four bytes equal that
                       CRC-32 of the bytes before them and the crc32 of
                       pli-engine; then one byte of a bucket file is
                       changed and check reports its checksum
    portable_bytes.rs  a check of the source text of pli-engine,
                       pli-local and pli-columnar: no to_ne_bytes or from_ne_bytes, no
                       usize written or read as it is, every number read
                       is a u32, a u64 or an i64 in little-endian byte
                       order; a floating-point number goes through
                       to_bits and from_bits, as a u64; column.rs and
                       column_file.rs of the engine are among the files
                       it checks, and column_file.rs among those that
                       must write and read numbers, as are
                       description_file.rs, table_list.rs and
                       deleted_rows.rs of pli-columnar
    column_file.rs     the column file as a table will use it: a file of
                       29 columns, int, float and text in turn, and 4000
                       rows from a fixed seed, with missing values, is
                       written; two of the columns and the row numbers
                       are read back and every value is compared, and
                       the bytes read are below a fifth of the length
                       of the file; then one byte inside another column
                       is changed: that column is refused with a
                       checksum error that names it, and the two
                       columns from before are still read
    table_description.rs  a table and its description: the table of six
                       columns and three projections from "How a table
                       works" in milestone-4.md is made on a folder,
                       closed and opened, and has the same description;
                       each broken rule of a description is refused with
                       its message; a second open of the folder is
                       refused while the table is open; a table dropped
                       without a close is opened again
    table_insert.rs    rows inserted into a table: a projection indexed
                       on an int, one on a float and one on a text
                       column, buckets of 64 rows and up to 8 open
                       buckets; 6000 rows from a fixed seed, one at a
                       time and in lists, many with equal indexed
                       values and some with missing values; rows_of of
                       every projection equals the inserted rows,
                       sorted by indexed value and row number; the
                       table has written column files, named columns-
                       and a number; each kind of refused row is
                       refused with its message, alone and in a list,
                       and changes nothing
    table_query.rs     range queries on a table: a projection of 29
                       columns indexed on an int, one indexed on a
                       float and one on a text column, buckets of 100
                       rows and up to 8 open buckets; 8000 rows from a
                       fixed seed, in ascending order of the int, many
                       with equal indexed values and some with missing
                       values; 150 ranges from the seed on each
                       projection, with each kind of end, with all
                       columns or named ones in another order, equal
                       the same range of a list the test keeps, in row
                       numbers, values and order; a narrow range on
                       the int projection opens fewer than a tenth of
                       the column files of that projection, and a
                       query for 2 of the 29 columns reads fewer than a
                       fifth of the bytes of the same range with all
                       columns
    table_reopen.rs    a table closed and opened again: a projection
                       indexed on an int, one on a float and one on a
                       text column, buckets of 40 rows and up to 6 open
                       buckets; 1500 rows from a fixed seed, with
                       missing values, are inserted, the table is
                       closed and opened, and every projection equals
                       a list the test keeps, through select with no
                       range and with 40 ranges from the seed; 700 rows
                       more, a close, an open, and the same checks;
                       then, each on a copy of the folder: a list with
                       a changed byte is refused and no file has
                       changed; a removed column file is refused by
                       its name; a column file and temporary files the
                       list does not name are gone after an open; and
                       rows inserted before a drop without a close are
                       there after the next open, from the log, with
                       all rows from before the last close
    table_recovery.rs  a table dropped without a close and opened again:
                       a projection indexed on an int, one on a float
                       and one on a text column, buckets of 32 rows and
                       up to 6 open buckets; five rounds, each with
                       rows from a fixed seed, with missing values,
                       inserted one at a time and in lists, a drop
                       without a close, an open, and every projection
                       checked against a list the test keeps, through
                       rows_of and through select with no range and
                       with 20 ranges from the seed; a new table, with
                       every row in the log; after a clean close, with
                       rows in the column files of the list and in the
                       log; with a small max_log_bytes, where the table
                       makes save points by itself and the log stays
                       small; with the log cut in the middle of its
                       last record before the open, where every row
                       but the last is there, in every projection, and
                       the last is in none; and with sync_writes
    table_delete.rs    rows deleted from a table: a projection indexed
                       on an int, one on a float and one on a text
                       column, buckets of 16 rows, up to 5 open buckets
                       and a max_log_bytes of 4000 bytes, so the table
                       makes save points by itself; steps from a fixed
                       seed, each an insert of up to 20 rows, a delete
                       by row numbers, with numbers that no row has,
                       that are given twice and that were deleted
                       before, a delete by a range on one of the three
                       indexed columns, or an insert of rows that equal
                       deleted ones; the test keeps a list of the rows
                       that are there, checks what every delete
                       returns against it, and after every 4 steps
                       checks every projection against it, through
                       rows_of and through select with no range and
                       with 12 ranges from the seed; the same after a
                       drop without a close and an open, and after a
                       close and an open; in a round of deletes alone
                       the bytes of every column file from before it
                       are unchanged, also after a drop and an open;
                       rows that equal deleted ones are there under
                       new row numbers, and the deleted ones are not;
                       and a query with no range deletes every row,
                       after which the table takes rows again
    table_conditions.rs  queries with conditions on a table: a
                       projection indexed on an int, one on a float
                       and one on a text column, each with an int, a
                       float and a text column, buckets of 50 rows and
                       up to 6 open buckets; 3000 rows from a fixed
                       seed, with missing values; on each projection
                       150 queries from the seed with a range and one
                       condition, 150 with a range and two conditions
                       and 150 with one to three conditions and no
                       range, with every comparison, on any column of
                       the projection, with all columns or named
                       ones, equal the same query on a list the test
                       keeps, in row numbers, values and order; on
                       every projection a query whose condition no row
                       passes reads fewer column bytes than the same
                       query without the condition, from the same
                       files; nine deletes with conditions, of each
                       of the three kinds on each projection, return
                       the number of rows the list expects and leave
                       every projection equal to the list; and 30
                       queries of each kind more are checked after
                       the deletes, and again after a close and an
                       open
    table_aggregate.rs  counts, sums, lowest and highest values and
                       averages on a table: a projection of 29
                       columns indexed on an int, one indexed on a
                       float and one on a text column, each with int,
                       float and text columns that are not indexed,
                       buckets of 50 rows and up to 6 open buckets;
                       4000 rows from a fixed seed, with missing
                       values, and about one in eight deleted; on
                       each projection 120 ranges from the seed, each
                       with and without a condition, are asked for
                       Count, CountOf, Min and Max, and Sum and Avg
                       of the int and float columns, of all four
                       columns of a narrow projection and of four of
                       the wide one, in one call, and every value
                       equals a direct computation on a list the test
                       keeps, a float bit for bit; and a Count over a
                       range of the projection of 29 columns reads
                       fewer than a fifth of the column bytes that a
                       select of all columns reads for the same range
    key_types.rs       the four key types, through the public interface
                       of pli-engine only: 5000 keys of each type from a
                       fixed seed are written one after the other into
                       one list of bytes and read back in order, and a
                       sort of the keys by Ord is checked against a sort
                       of the plain values, with f64::total_cmp for the
                       floating-point numbers and the bytes for the text;
                       and 4000 intervals of each key type from a fixed
                       seed, whose contains and overlaps are checked
                       against a direct comparison of the ends; and every
                       one of the 5000 keys of each type is turned into
                       text with to_text and read back with from_text,
                       which gives the same key
    open_buckets.rs    the open buckets, through the public interface of
                       pli-engine only: 40,000 String keys, and 40,000
                       FloatKey keys, from a fixed seed, puts and some
                       deletes, go through an OpenBuckets with a capacity
                       of 16 and at most 48 open buckets; the test keeps
                       a model of its own, a sorted list of starts, and
                       checks that every full bucket that is handed out
                       holds only keys of the range it owned at that
                       moment, that the number of open buckets never
                       passes the highest number, that the starts are
                       the model's after every key, and that every key
                       that was sent is in exactly one bucket, handed
                       out or still open
    check_key_types.rs the check of a folder for a store of String keys
                       and one of FloatKey keys, each made through Store
                       with several bucket files: key_type gives the key
                       type and check finds no problem; one byte of a
                       bucket file is changed, and check reports its
                       checksum; another bucket file is replaced with one
                       written with write_bucket_file that holds a key
                       outside the range of the file, and check reports
                       KeyOutsideRange with that key as text; neither
                       function changes a file of the folder
    data/              the kept stores: small store folders, about one
                       kilobyte each, written once, committed, and never
                       written again; git treats them as binary
      store-bucket-3-list-3-log-2/   the formats of today: bucket files of
                       version 3, which name the key type u64, with puts
                       and deletes, a list of version 3, which names the
                       key type u64 too and holds the starts of four open
                       buckets, the file `lock`, and a log of version 2,
                       which names the key type as well, with writes that
                       are in no bucket file, as after a crash
      store-bucket-3-list-2-log-2/   the formats of issue 111: the same
                       with a list of version 2, from before the list
                       named its key type
      store-bucket-3-list-2-log-1/   the formats of issue 110: the same
                       with a log of version 1, from before a log named
                       its key type
      store-bucket-2-list-2-log-1/   the formats of issue 47: bucket files of
                       version 2 with puts and deletes, the list, the
                       file `lock`, and a log with writes that are in no
                       bucket file, as after a crash
      store-bucket-1-list-2/   the formats of milestone 1: bucket files of
                       version 1 and a list of version 2, with no log
```

[`file-formats.md`](file-formats.md) lists the files of a store folder and
of a table folder with their format versions, and states the rule: a change of a format gets a new
version number, every older version is still read, and a new kept store is
added under `e2e/tests/data/` next to the old ones, which stay.

## The three kinds of test

| Kind | Where it lives | What it may use | What it proves |
| ---- | -------------- | --------------- | -------------- |
| Unit | In the same file as the code, in a `#[cfg(test)] mod tests` block at the bottom | Anything in that crate, private items included | One function or type does what it should |
| Integration | `<crate>/tests/*.rs` | Only the crate's public API, as another crate would | The crate works as a whole from outside |
| End-to-end | `e2e/tests/*.rs` | Several crates together, used the way a user would | The stores work as products: write, restart, read back; several nodes |

Rules for all of them:

- Every new public function comes with a unit test, and the test is written
  before the code.
- A behaviour a user of the crate relies on gets an integration test.
- Every change in behaviour comes with an end-to-end test that covers it, not
  only unit tests. The issue names that test in its "Done when" list. An issue
  that changes no behaviour, such as documentation or settings, says so.
- A bug fix starts with a test that fails because of the bug.
- A test that writes files uses a temporary folder and never the repository.
  The one exception is `e2e/tests/kept_store_write.rs`, which writes a new
  kept store into `e2e/tests/data/`: a kept store has to be committed, so it
  cannot be made in a temporary folder. That test is ignored in normal runs
  and never writes into a folder that is there.
- Test inputs in git stay small (a few kilobytes). Large datasets are not
  committed; see `data/README.md`.
- Unit and integration tests are fast and need nothing outside the machine: no
  network, no database, no container.

## Commands

The factory runs these on every change, in its container: first the fast
checks, then the end-to-end tests. The commands are in
`.sandcastle/factory.json`.

The same file names the release of the mini factory this project runs on, as
`factoryVersion`: 1.1.0. A newer release reaches this project only when that
number is changed, in a pull request that a person merges.

The container is built from `.sandcastle/Dockerfile`: the factory's base
image, then the Clang library, then the Rust toolchain with `rustfmt` and
`clippy`. The Clang library is there for one thing: the crate `rocksdb`
compiles RocksDB from its C++ source and reads its headers with Clang. Only
the comparison program of milestone 3 uses it, behind a switch that is off by
default, so the commands below do not build RocksDB. After a change to the
Dockerfile the image is rebuilt with `factory build-image`.

```
checks       cargo fmt --all -- --check
             cargo clippy --workspace --all-targets -- -D warnings
             cargo test --workspace --exclude pli-e2e
e2e          cargo test -p pli-e2e
```

CI (`.github/workflows/ci.yml`) runs seven jobs on every pull request and
every push to `main`. The end-to-end tests run apart from the fast checks, in
their own job. The factory knows that job by its name, `e2e`, and does not
accept a pull request on which it did not run. The third job, `perf`, runs
the performance program once for each load pattern, with the same size and
seed every time. These three jobs run on Linux (`ubuntu-latest`):

```
job check    cargo fmt --all -- --check
             cargo clippy --workspace --all-targets -- -D warnings
             cargo test --workspace --exclude pli-e2e
job e2e      cargo test -p pli-e2e
job perf     cargo build --release -p pli-bench
             ./target/release/pli-bench --pattern <sequential|random|drifting>
                 --keys 100000 --seed 1 --bucket-capacity 1000
                 --lookups 1000 --scans 100 --scan-width 100
```

The other four jobs run the tests on macOS (`macos-latest`) and on Windows
(`windows-latest`), because the store is meant to be portable. They do not
run `cargo fmt`; the job `check` does that. Each of the four has a time
limit:

```
job check-macos      cargo clippy --workspace --all-targets -- -D warnings
                     cargo test --workspace --exclude pli-e2e
job check-windows    the same two commands
job e2e-macos        cargo test -p pli-e2e
job e2e-windows      the same command
```

Code and tests must be right on all three systems: paths are built with
`Path::join`, nothing depends on the path separator or on line endings, and
no test renames or removes a file that is still open.

The job `perf` writes the three tables to its summary page and saves them
with the run, as the file `perf-table.txt` in the artifact `perf-table`. It
fails when the program fails. It compares the timings with nothing, so a slow
run does not fail it.

The performance program is also run by hand, in a release build. `README.md`
says how to read its table and where to find the table of a CI run:

```
cargo run --release -p pli-bench -- --help
```

The seven jobs of CI build the comparison program without the feature
`rocksdb`, so none of them compiles RocksDB, and none runs the program
beyond its tests. `README.md` says how to read its table:

```
cargo run --release -p pli-compare -- --help
```

The comparison has a workflow of its own, `.github/workflows/compare.yml`,
named `Compare`, with one job, `compare`, on Linux (`ubuntu-latest`). It
builds the program in a release build with RocksDB. It runs in two cases
and in no other: not on other pull requests, and not on a push to `main`.

- **Started by hand**, with the number of keys as its input, and the bucket
  capacity and the number of open buckets of `pli`. It runs the four stores
  for the three load patterns, with the sizes of `docs/milestone-3.md`.
- **On a pull request that changes `compare/`, `Cargo.lock` or the workflow
  file.** It runs the tests with RocksDB switched on, and then the same run
  at a small size, so the RocksDB code cannot break unseen.

```
job compare  cargo build --release -p pli-compare --features rocksdb
  on a pull request only:
             cargo clippy --release -p pli-compare --features rocksdb
                 --all-targets -- -D warnings
             cargo test --release -p pli-compare --features rocksdb
             cargo test --release -p pli-e2e --features rocksdb
  then, once for each load pattern:
             ./target/release/pli-compare --pattern <sequential|random|drifting>
                 --seed 1 --keys <keys> --lookups 100000 --scans 1000
                 --scan-widths 100,10000
                 --bucket-capacity <capacity> --open-buckets <open buckets>
  on a pull request the sizes are small and fixed:
                 --keys 20000 --lookups 1000 --scans 100
                 --scan-widths 100,1000
                 --bucket-capacity 1000 --open-buckets 16
```

The tests run in a release build in this job, so that RocksDB is compiled
once, for the tests and for the run. What cargo built is kept between runs
with GitHub's cache, under a key made of the Rust version and `Cargo.lock`,
so only the first run after a change of either compiles RocksDB. A pull
request can use what a run on `main` kept, and not what another pull
request kept.

The job writes the tables to its summary page and saves them with the run,
as the file `compare-tables.txt` in the artifact `compare-tables`. The file
starts with the commit, the date, the machine and the compiler. The job
fails when a store was left out by the check or failed; the tables of the
other stores are still saved. It compares the timings with nothing. It has
a time limit: 45 minutes on a pull request, 180 minutes when started by
hand. It is not a required check of `main`, and it must not be made one: a
check that does not run on every pull request would block the others.
`README.md` says how to start it and where to find the tables.

## Skills (`.claude/skills/`)

A skill is a short page of instructions for the agent, with small scripts
next to it, for one routine job: `SKILL.md` and a folder `scripts/` in
`.claude/skills/<name>/`. Claude Code loads the skills of the project it is
opened in. A person can run the scripts by hand.

```
.claude/skills/
  run-tests/   run the checks and the tests: all of them, one crate, or
               one test; scripts/run.sh runs a cargo command directly or
               in the factory's container, scripts/checks.sh runs the
               commands of .sandcastle/factory.json
  run-bench/   run the performance program for the three load patterns
               and read its table: scripts/bench.sh builds pli-bench in
               release mode, runs it and ends with a summary; it uses
               run.sh of run-tests
  read-ci/     read the state of CI for a pull request or a branch:
               scripts/ci-state.sh tells a job that failed from a job
               GitHub cancelled and prints why a job failed;
               scripts/rerun-cancelled.sh starts cancelled jobs again
  run-factory/ take one issue through the mini factory to a merged pull
               request: scripts/ready.sh says whether a run can start,
               scripts/run-issue.sh runs one issue, scripts/watch-pr.sh
               looks after an open pull request; each ends with one line
               that says how it ended
  write-issues/ turn the rows of a milestone page into issues the factory
               can build: issue-template.md is the form of an issue,
               scripts/check-issue.sh checks a text against the rules
  sort-findings/ sort what the factory's reviewer left open on a pull
               request: a small finding goes back to the factory, a
               decision goes to Hai; scripts/findings.sh prints the
               verdict and the open findings
  report-status/ say in a few lines where the work stands, with what
               waits for Hai first; scripts/status.sh gathers the facts
               from GitHub and changes nothing
```

Rules for a skill:

- It holds no password, key, token, account name or private path. This
  repository is public.
- A script reads the project's commands from `.sandcastle/factory.json`. It
  does not repeat them, so it cannot drift from what the factory and CI run.
- A script uses `cargo` directly when it is installed and the factory's
  container when it is not, so it works on a machine without a Rust
  toolchain, in the container and in CI.
- A skill is added when a job was worked out by hand more than once. It is
  changed in the same pull request as the thing it describes: a change to
  the commands, to the crates or to how the factory is run brings its skill
  up to date.
- Before a skill is merged, a fresh agent that has only the skill and one
  line of request uses it for a real task, and the pull request says what
  happened.

The plan for the first seven skills is in [`skills-step.md`](skills-step.md).

## Not settled yet

- The crate name `pli-cloud` is proposed. It can still change before the
  first issue uses it. `pli-engine`, `pli-local`, `pli-columnar`, `pli-bench`, `pli-cli`, `pli-compare` and `pli-e2e` are in use.
- Where benchmarks against the research code live, and how they are run.
