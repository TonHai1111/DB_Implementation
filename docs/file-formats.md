# File formats: the files of a store folder

The portable store, `pli-local`, keeps a store in one folder. This page lists
every file of that folder. The bytes of each format are described in the
documentation at the top of the module named in the last column, and not a
second time here.

| File | What it holds | Format version | Described in |
| ---- | ------------- | -------------- | ------------ |
| `bucket-000001`, `bucket-000002`, ... | A bucket file: the entries of one full bucket, puts and deletes, in arrival order. The number in the name is the bucket id in decimal digits, at least six of them. It is written once and never changed. | 3 is written: it names the key type of the file, and the store writes `u64`. 2, with no key type, and 1, in which every entry is a put, are still read, as files of `u64` keys. | `engine/src/bucket_file.rs` (`pli_engine::bucket_file`) |
| `store-list` | The store list, the state of the store at its last save point: the key type of the store, every bucket file with its id and key range, the start of every open bucket but the first, the next bucket id and the next sequence number. | 3 is written: it names the key type of the store, and the store writes `u64`. 2, with no key type and with owned ranges in place of starts, and 1, with no owned ranges either, are still read, as lists of `u64` keys. | `local/src/store_list.rs` (`pli_local::store_list`) |
| `store-log` | The log: one record for every put and delete since the last save point, added to its end before the write is confirmed. A store that was closed has a log with no record. | 2 is written: it names the key type of the file, and the store writes `u64`. 1, with no key type, is still read, as a log of `u64` keys. A log of version 1 is added to and not rewritten, because a record of a `u64` key has the same bytes in both versions; it becomes a file of version 2 at the next save point, which starts the log again. | `engine/src/log.rs` (`pli_engine::log`) |
| `lock` | Nothing. The file is empty: the store holds a lock of the operating system on it while it is open, so that one program at a time uses the folder. | None: it has no bytes. | `local/src/store.rs` (`pli_local::store`) |
| `bucket-000001.tmp`, `store-list.tmp` | A bucket file or a store list that is being written. It gets its real name when it is complete. One that a crash left is removed when the store is opened, and is never read. | That of the file it becomes. | `engine/src/bucket_file.rs` and `local/src/store_list.rs` |

`local/src/store.rs` describes the folder as a whole: which file is written
when, and what `Store::open` does with each.

## The column file

The engine has a second kind of bucket file, the column file. It is not a
file of the store folder above: a table of `pli-columnar` writes its full
buckets as column files, under the names in the list of a table folder below.

| File | What it holds | Format version | Described in |
| ---- | ------------- | -------------- | ------------ |
| The caller chooses the name. | A column file: the rows of one bucket of a projection of a table, laid out by column. After a header with the marker `PLICOLMN` comes a directory with one line for the row numbers and one for each column: the type of the column, where its part starts, how many bytes it has and the CRC-32 of those bytes. The header and the directory have a CRC-32 of their own. Then come the parts: the row numbers, and each column, with one bit for each row when the column has missing values. One column is read without the others. It is written once and never changed. | 1 is written and read. | `engine/src/column_file.rs` (`pli_engine::column_file`) |
| The name with `.tmp` at its end. | A column file that is being written. It gets its real name when it is complete. | That of the file it becomes. | `engine/src/column_file.rs` |

## The files of a table folder

The columnar database, `pli-columnar`, keeps a table in one folder: its
description, its rows as column files, and the table's list, which says
which column files belong to which projection, the row numbers of its
deleted rows, and its log. The five files
so far are `table-description`, version 1, `table-list`, version 1,
`deleted-rows`, version 1, the
column files, version 1, and `log`, a log of the engine of version 2. A
full bucket is written as a column file when it fills. The rows of the open
buckets are in memory until a save point writes them as column files too,
and the list after them, and starts the log again, empty. `Table::close`
makes a save point, and the table makes one by itself when the log has
grown past `Options::max_log_bytes`. Every row is added to the log, whole,
before its insert is confirmed. `Table::open` reads the list, has the table
as it was at its last save point, and then puts every row of the log into
every projection. So a table that is dropped without a close, or whose
program crashed, opens with every row whose insert was confirmed.

A delete changes no column file: it puts the row number of the row onto
the table's list of deleted rows, which is in memory and which every query
skips. Every delete is added to the log before it is confirmed, as one
delete record for each deleted row. A save point writes the whole list of
deleted rows as the file `deleted-rows`, before it writes the table's
list. `Table::open` reads that file and then the deletes of the log, so it
has every delete that was confirmed. A folder without the file has no
deleted rows.

| File | What it holds | Format version | Described in |
| ---- | ------------- | -------------- | ------------ |
| `table-description` | The description the table was made with: after the marker `PLITABLE` and the format version, the columns in their order, each with its name and the number of its type, and the projections, each with its name, the names of its columns and the name of its indexed column. A name is its length, a `u32`, and its bytes in UTF-8. A CRC-32 of every byte before it is at the end. It is written once, by `Table::create`, and never changed. | 1 is written and read. | `columnar/src/description_file.rs` (`pli_columnar::description_file`) |
| `table-list` | The table's list, the state of the table at its last save point: after the marker `PLITLIST` and the format version, the next row number, the number of the next column file, and for every projection, in the order of the description, its column files, each with its number and its lowest and highest indexed value, and the starts of its open buckets, the lowest value of every open bucket but the first. Every number is little-endian, and an indexed value is the bytes `Key::write_to` of the engine writes: 8 bytes for an `int` or a `float`, and the length, a `u32`, and the bytes of a `text`. A CRC-32 of every byte before it is at the end. A save point writes it, in place of the list of the save point before: `Table::close` makes one, and the table makes one by itself when its log has grown large. A table that never made a save point has none: its rows are in its log. | 1 is written and read. | `columnar/src/table_list.rs` (`pli_columnar::table_list`) |
| `deleted-rows` | The row numbers of the deleted rows of the table at its last save point: after the marker `PLIDELET` and the format version, the number of rows, a `u64`, and the row numbers, each a `u64`, in ascending order, no number twice. Every number is little-endian. A CRC-32 of every byte before it is at the end. A save point writes it, in place of the file of the save point before, and before it writes the table's list. A table that never made a save point has none, and a folder without the file has no deleted rows. | 1 is written and read. | `columnar/src/deleted_rows.rs` (`pli_columnar::deleted_rows`) |
| `log` | The log of the table: one record for every row that was inserted and one for every row that was deleted since the last save point, added to its end before the insert or the delete is confirmed. It is a log of the engine with `u64` keys. The record of a deleted row is a delete record of the engine's log: its key is the row number of the deleted row, its sequence number is not used and is 0, and it holds nothing else. The records of all rows that one call of `Table::delete_rows` or `Table::delete` deletes are added with one write, and a call that deletes nothing writes nothing. The record of an inserted row is a put: its key is the row number, its sequence number is not used and is 0, and its value is the values of all columns of the row, in the order of the columns of the description. One value is one byte, 0 for a missing value or the number of its column type, 1 for `int`, 2 for `float` and 3 for `text`, and then the value: 8 bytes for an `int`, the `i64`; 8 bytes for a `float`, its bits as a `u64`; and for a `text` its length in bytes, a `u64`, and its bytes in UTF-8. Every number is little-endian. A row is one record, so a row that a crash cut short is left out whole. A list of rows given to `Table::insert_rows` is added with one write. A save point starts the log again, empty, so a table that was closed has a log with no record. `Table::create` makes the file, and so does a `Table::open` that finds none. | 2 is written, with the key type `u64`. The log of a table was never written in version 1. | `engine/src/log.rs` for the file and its records, and `columnar/src/row_bytes.rs` (`pli_columnar::row_bytes`) for the row in a put record and for what a delete record holds |
| `lock` | Nothing. The file is empty: the table holds a lock of the operating system on it while it is open, so that one program at a time uses the folder. | None: it has no bytes. | `columnar/src/table.rs` (`pli_columnar::table`) |
| `columns-000001`, `columns-000002`, ... | A column file of the engine, as above: the rows of one bucket of one projection, a full one or one that held rows at a save point, with the row numbers and every column of the projection in its order, the rows in the order of their indexed value and then of their row numbers. The number has six digits and goes up by one for every file of the table, whichever projection it belongs to. The table's list says which projection that is. A column file that the list does not name was written after the last save point: it is removed when the table is opened, and is never read. Its rows are in the log, which holds every row since that save point, and come back from there. | 1 is written and read. | `engine/src/column_file.rs`, and `columnar/src/projection_rows.rs` for what a table puts into it |
| `columns-000001.tmp`, ... | A column file that is being written. It gets its real name when it is complete. One that a crash left is removed when the table is opened, and is never read. | That of the file it becomes. | `engine/src/column_file.rs` |
| `table-list.tmp` | A table's list that is being written. It gets its real name when it is complete. One that a crash left is removed when the table is opened, and is never read. | That of the file it becomes. | `columnar/src/table_list.rs` |
| `deleted-rows.tmp` | A file of deleted rows that is being written. It gets its real name when it is complete. One that a crash left is removed when the table is opened, and is never read. | That of the file it becomes. | `columnar/src/deleted_rows.rs` |
| `table-description.tmp` | A description that is being written. It gets its real name when it is complete. One that is next to a description is removed when the table is opened. | That of the file it becomes. | `columnar/src/description_file.rs` |

`columnar/src/table.rs` describes the folder as a whole: which file is
written when, and what `Table::open` does with each. `Table::open` fails,
and changes nothing in the folder, on a list it cannot use, with a
`TableListError` for a wrong marker, an unknown version, a wrong checksum, a
cut end, or a content that does not fit the description, on a column
file that the list names and that is not in the folder, with an error that
names the file, on a file `deleted-rows` it cannot use, with a
`DeletedRowsError` for a wrong marker, an unknown version, a wrong
checksum, a cut end, or row numbers that are not in ascending order, on a
log it cannot use, with the `LogError` of the engine
for a wrong marker, an unknown version or another key type than `u64`, and
on a put record of the log that is not a row of the table's description, with
an error that names the row number. A damaged or half-written end of the
log is no error: it is left out and cut off, as the log of a store is.

## On every machine

A store folder or a table folder written on one machine is read on every
other. Every number
in a file has a fixed size, a `u8`, a `u32`, a `u64` or an `i64`, and is in
little-endian byte order, whatever the machine. A floating-point number is
written as the `u64` of its bits (`to_bits`) and read back through
`from_bits`. No code that writes or reads
a store file uses the byte order of the machine (`to_ne_bytes`,
`from_ne_bytes`) or a number whose size is that of the machine (a `usize`
written as it is): a length is written as a `u64`, or as a `u32` in the log.
`e2e/tests/portable_bytes.rs` checks the source of `pli-engine`,
`pli-local` and `pli-columnar`, the column file, the description file, the
list of a table and the file of its deleted rows included, for this: a number that is read is a `u32`, a `u64` or an `i64`,
and nothing else, an `f64` read from bytes as it is included, is accepted.

## The rule for a change of a format

1. A change of a format gets a new version number. The bytes of a version
   that was once on `main` never get a second meaning.
2. Every older version is still read. The store may write only the newest.
   The one exception is the log, a file that is added to: records are
   added to a log of version 1 as it is, because a record of a `u64` key
   has the same bytes in version 1 and in version 2, so the file is not
   rewritten. The store starts it again, as version 2, at its next save
   point.
3. A new kept store folder is added next to the old ones, which stay. No
   kept store is ever written again or removed.

The module that holds the format describes every version it reads, and the
table above is updated in the same pull request.

## The kept stores

`e2e/tests/data/` holds small store folders that were written once and
committed. `e2e/tests/kept_store.rs` copies each to a temporary folder,
opens the copy and compares every key and a scan of the whole key range
with the content written out in the test. It runs on Linux, macOS and
Windows, so every build on every system must read them.

| Folder | Formats | What it is |
| ------ | ------- | ---------- |
| `store-bucket-3-list-3-log-2/` | bucket files of version 3, a list of version 3, a log of version 2 | Written by the store itself as it was at the end of issue 123. Six bucket files of the key type `u64` with puts and deletes, a list of the key type `u64` with the starts of four open buckets, the file `lock`, and a log of the key type `u64` with five writes that are in no bucket file, as a store has after a crash. |
| `store-bucket-3-list-2-log-2/` | bucket files of version 3, a list of version 2, a log of version 2 | Written by the store itself as it was at the end of issue 111. Four bucket files of the key type `u64` with puts and deletes, the list, the file `lock`, and a log of the key type `u64` with five writes that are in no bucket file, as a store has after a crash. |
| `store-bucket-3-list-2-log-1/` | bucket files of version 3, a list of version 2, a log of version 1 | Written by the store itself as it was at the end of issue 110. Four bucket files of the key type `u64` with puts and deletes, the list, the file `lock`, and a log with five writes that are in no bucket file, as a store has after a crash. `kept_store.rs` also opens a copy of it, writes to it, drops it without a close and opens it again: the log of version 1 is added to, and the old and the new writes are there. |
| `store-bucket-2-list-2-log-1/` | bucket files of version 2, a list of version 2, a log of version 1 | Written by the store itself as it was at the end of issue 47. Four bucket files with puts and deletes, the list, the file `lock`, and a log with five writes that are in no bucket file, as a store has after a crash. |
| `store-bucket-1-list-2/` | bucket files of version 1, a list of version 2, no log | The formats of milestone 1. Three bucket files and the list, with no log and no file `lock`. The code no longer writes bucket files of version 1, so the bytes were laid out by hand, following the descriptions of the formats. |

A store holds keys of one key type, the one it was made with, and writes
its bucket files, its list and its log with it. A folder whose list and log
both name another key type than the one it is opened with, or in which the
one of the two that is there does, holds a store of that key type:
`Store::open` fails with `Error::WrongKeyType`, which holds both key types,
and nothing is changed. The kept stores are stores of `u64` keys, and a
file from before the formats named their key type is one of `u64` keys.

A bucket file of version 3 with another key type than the store is a file
the store cannot use: `Store::open` fails with an error that names the
file. A log of version 2 that names another key type than the list does is
refused as a log, and is not changed, and a list of version 3 that names
another key type than the log does is refused with
`StoreListError::WrongKeyType`. `check` of `pli-local`, which `pli check`
calls, reads a store of any key type: it takes the key type from the list,
or from the log when the folder has no list, as the function `key_type`
does, and reports a bucket file or a log of another key type as a file
that cannot be used.

A folder is named after the versions of the formats in it.

The test `write_the_kept_stores` in `e2e/tests/kept_store_write.rs` wrote
these folders. It is ignored in normal runs, writes only a folder that is
missing, and is run by name:

```
cargo test -p pli-e2e --test kept_store_write -- --ignored
```

To add a kept store after a change of a format: add a function that writes
the new folder to that file, run the test, write the content of the folder
out in a new test in `kept_store.rs`, and commit the folder.

The file `.gitattributes` at the root marks everything under
`e2e/tests/data/` as binary, so git changes no byte of a kept store on any
system: it converts no line ending, on Windows either.
