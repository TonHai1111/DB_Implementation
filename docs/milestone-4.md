# Milestone 4: portable columnar database

Part of the [milestones](milestones.md). Drafted by Claude on 2027-01-01
from a voice call with Hai that day. The choices marked "Hai" below are the
ones he made on that call. The ones marked "Claude proposes" were put to
him as a list afterwards, and he had the page merged with them the same day.

State: in progress since 2027-01-01. The first three stages are built: the
engine takes keys of any type (#106 to #112), so does the key-value store,
with `pli` and `pli-bench` (#122 to #127), and the key-value store has the
nearest search (#135 to #138). Of the fourth stage, the table, the first six
issues are built, #144 to #149, and the other nine are written, #158 to
#166. The issues of the last two stages are written when the table is
built, and their rows get their GitHub numbers then.

## The goal

A table with typed columns on one device, stored column by column, and
indexed the way the papers index a column store: the table is split into
groups of columns, called projections, and each projection has one indexed
column with its own PLI index.

At the end a person can:

- **Make a table** with columns of whole numbers, floating-point numbers and
  text, split into projections.
- **Load rows** from a CSV file, add rows one at a time, and delete rows.
- **Ask for the rows in a range** of an indexed column, with only the
  columns that are wanted, and for a count, a sum, the lowest, the highest
  or the average over them.
- **Ask for the nearest rows**: the k rows whose indexed value is nearest to
  a given value. The key-value store gets the same search.
- **Do all of it three ways**: from Rust, from the program `pli`, and in a
  small SQL.
- **Use keys of more types in the key-value store** too: signed whole
  numbers, floating-point numbers and text, next to the `u64` of today.
- **Rely on it** as on the key-value store: a crash of the program loses
  nothing that was confirmed, and it runs on Linux, macOS and Windows.

It is not tuned. The tuning is milestone 6, for both stores at once.

## What the papers give, and what they leave open

The LDI and Min-Max papers describe the setting: projections, each with its
own index on one column; a row is written into every projection; every query
is a range on the indexed column of one projection. Their model is simple on
purpose: no column is in two projections, and no projection has to hold all
columns.

The papers leave these open, and this page fills them in:

| Open in the papers | Filled in here |
| --- | --- |
| How a row is deleted by the store itself. PLI and PLI+ only say that the index needs no change for a delete, and that an update is a delete and an insert. | A list of deleted row numbers. |
| How the rows of a bucket are laid out in its file. | Column by column. |
| How a row is named across projections. | A row number. |
| Keys that are not whole numbers. | An engine that takes any key type with an order. |
| Searches for the nearest values. | On one index, for number keys. |
| Queries that use more than one index. | Not in this milestone. See [left for later](#left-for-later). |

## Choices

| Question | Choice | Why | Who |
| -------- | ------ | --- | --- |
| The model of a table | The papers' simple model. Every column is in exactly one projection. Every projection has exactly one indexed column. A table may have one projection or several. | It is the setting of the LDI and Min-Max experiments, so their results can be checked against it. Hai agreed on the call to one index for each projection; the rest of the model was not talked through. | Claude proposes |
| What can be done with a row | Insert and delete. An update is a delete and an insert of the whole new row. | Hai: a store without delete makes little sense, and PLI and PLI+ already say how the index treats one. | Hai |
| How a delete is stored | Every row gets a row number when it is inserted, and every projection keeps it with the row. A delete adds the row's number to a list of deleted rows, which the table keeps and every query skips. No bucket file and no index entry is changed. The space comes back when buckets are merged, in milestone 6. | It is what PLI says: the index does not change for a delete. C-Store and Vertica do the same. | Hai |
| The layout inside a bucket file | By column: all values of one column together, then the next column, with a small table that says where each column starts and a checksum for each column. A query reads only the columns it needs. | This is what makes the store columnar inside a projection. Hai: a user who picks a columnar database knows that putting a whole row together costs more. | Hai |
| How many indexes a query uses | One. A range query and a nearest search work on the indexed column of one projection. | Hai: the buckets are built for one index key. An index on several keys is a different design and needs thinking through first. | Hai |
| Keys of more types | The engine is written once for any key type that has an order, not only `u64`: intervals, buckets, the IB-Tree, the bucket file, the log and the open buckets. Four key types in this milestone: `u64`, signed whole numbers, floating-point numbers and text. | Hai: a column store needs indexes on several kinds of column, so the work comes now or later, and better now. Claude first recommended turning every indexed value into a `u64`; Hai chose the full way and does not mind the number of issues. | Hai |
| How it is used | A Rust library, commands in `pli`, loading from a CSV file, and a small SQL. | Hai asked for the SQL on top of the first three, because it reads better. | Hai |
| How ranges of open buckets start and change | As in the key-value store: one range at the start, split at the median when a bucket fills, up to a limit. The interval tuning of LDI stays in milestone 6. | Hai, 2027-01-01: keep what is built and move on. The tuning then serves both stores. | Hai |
| The nearest search, for which keys | Number keys only: `u64`, signed whole numbers and floating-point numbers. A text key gets range queries, which also answer "starts with". | Two numbers have a distance. Two texts have no natural one. Said on the call as the default; Hai did not object. | Claude proposes |
| The order of each key type | Whole numbers and floating-point numbers by value. "Not a number" is refused as an indexed value, and `-0.0` counts as equal to `0.0`. Text is ordered by its bytes in UTF-8, which is the order of Unicode code points, not the order of any language. | Each is the plainest order that is the same on every machine. | Claude proposes |
| Column types of a table | `int`, a signed whole number of 64 bits; `float`, a floating-point number of 64 bits; `text`. Any of the three can be the indexed column. | The taxi data of the papers needs these three. Dates and times can be stored as whole numbers for now. | Claude proposes |
| Missing values | A column that is not indexed may have rows with no value. The indexed column of a projection may not. A sum or an average leaves such rows out. | Real data, the taxi data included, has empty fields. An index needs a value to place the row. | Claude proposes |
| Which columns a query may name | Columns of one projection only. A query that names columns of two projections is refused with a message that says so. | A projection is found by its own indexed value, not by row number, so fetching the other columns of a row from another projection would read that whole projection. The papers' queries use one projection as well. | Claude proposes |
| Conditions on other columns | A query may add conditions on other columns of the same projection. They are checked row by row on what the index returned; no second index is used. | It makes the SQL useful, and it is a filter, not a second index. | Claude proposes |
| What the SQL covers | `CREATE TABLE` with its projections, `INSERT`, `DELETE`, and `SELECT` with a column list or `COUNT`, `SUM`, `MIN`, `MAX`, `AVG`, a `WHERE` with `BETWEEN`, `=`, `<`, `<=`, `>`, `>=` and `AND`, and `LIMIT`. One word of our own, `NEAREST`, for the nearest search. No `UPDATE`, `JOIN`, `GROUP BY`, `ORDER BY` or `OR`. | The smallest set that says every query of this milestone. `UPDATE` of one column would need the row's other columns from every projection. The parser is written by hand, as the programs read their arguments, with no dependency from outside. | Claude proposes |
| The order of the rows in an answer | By the indexed value, lowest first; rows with equal values by row number. The nearest search gives the nearest first; of two rows at the same distance, the one with the lower value first. | A fixed order makes every answer checkable in a test. | Claude proposes |
| How the engine is made generic | With Rust generics: the code is written once with a type parameter `K` for the key, and the compiler makes a copy for each key type that is used, so nothing is slower at run time. A trait, `Key`, says what a key type must offer: an order, and bytes that are written the same on every machine. Each type gets `K = u64` as its default, so the code that exists keeps compiling while one module after the other is changed. | One module per issue keeps every change small enough to review. A "trait" is Rust's word for a set of functions a type promises to have. | Claude proposes |
| A table picks its key types when it is opened | A projection is one of four kinds, one for each key type, chosen from the table's description when the table is opened. | Generics are fixed when the program is compiled, and a table's column types are known only when it runs. | Claude proposes |
| Where the open buckets live | The code that keeps the open buckets, routes a key to the one that owns it and splits a range at the median moves from `pli-local` into the engine, so the table uses the same code for every projection. | Two copies would drift apart, and milestone 6 tunes exactly this code. | Claude proposes |
| Two kinds of bucket file | The key-value store keeps its bucket file, in a new version 3 that names its key type. A projection writes a second kind, the column file, with its own marker and version 1. | Hai agreed to the layout by column. Claude proposes keeping it as a file kind of its own, since an entry of the key-value store is a key and one value, with deletes, and a bucket of a projection is rows of several typed columns. | Claude proposes |
| Crash safety of a table | The same promise as the key-value store. One log for the whole table: a row is added to it whole, before the insert is confirmed, and a delete too. Save points as in the key-value store. The engine's log is used as it is, with the row number as the key of a record. | A row must be in every projection or in none, so the projections cannot each have a log of their own. | Claude proposes |
| Several threads on a table | Any number of threads may query while one writes. Writes are taken one at a time, through a lock. Writes that wait are not put into the log together, as the key-value store does. | Enough for this milestone. Grouping the writes is tuning. | Claude proposes |
| What an error of a write means | The table is unchanged, and the same call can be made again. A write is confirmed once it is in the log. The one exception is a log that cannot be forced to disk, which has an error of its own. | A caller that tries again must not insert a row twice. Loading a file and SQL need the same: a statement that fails has changed nothing. Written on 2027-01-02, after the reviews of #145 and #146. | Claude proposes |
| A crash in the middle of a write of several rows | The next open may find the first rows of the list and not the others. Each row is still in every projection or in none. | The log writes one record for each row. A write of several rows that is whole or not there at all would need a new record kind in the log. | Claude proposes |
| The nearest search with a range or conditions | The k nearest among the rows that pass them. | It says "the ten trips nearest to 5 miles with 2 passengers" in one query. Such a search may read many files, since rows that do not pass are not counted. | Claude proposes |
| The sums over no rows | The count is 0. The sum, the lowest, the highest and the average are missing. | It is what SQL gives. | Claude proposes |
| Where the code lives | Two new crates: `columnar/` (`pli-columnar`), the table, and `sql/` (`pli-sql`), the SQL. Both use only crates of this workspace. The program stays `pli`, with new commands. | One crate per product, as `local/` is for the key-value store. The SQL is text handling and is kept out of the table's crate. | Claude proposes |
| The data for tests and for the first numbers | Made by the performance program from a seed: a table shaped like the taxi table of the LDI paper, in three projections of 29, 4 and 5 columns. No real data is committed. | Tests need the same rows on every run. The real taxi data is for the comparison of milestone 5. | Claude proposes |

## How a table works

The example is the table of the LDI experiments, cut down to six columns.

```text
table trips
  projection by_id        columns id, vendor, pickup_time     indexed on id
  projection by_distance  columns distance, passengers        indexed on distance
  projection by_amount    columns amount                      indexed on amount
```

1. **Insert.** A row gets the next row number. The row, with its number, is
   added to the table's log. Then each projection takes its own columns of
   the row and puts them, with the row number, into the open bucket that
   owns the row's indexed value. Many rows may have the same indexed value;
   all of them are kept.
2. **A full bucket** is written to disk as one column file: the row
   numbers, then each column of the projection, each with its own checksum.
   The lowest and highest indexed value of the file go into the projection's
   IB-Tree.
3. **A range query** names one projection's indexed column and a range. The
   IB-Tree gives the files whose range overlaps it. From each file the
   indexed column, the row numbers and the wanted columns are read, and no
   other column. Rows outside the range and rows on the list of deleted rows
   are dropped.
4. **A nearest search** reads the buckets around the value, nearest first,
   and keeps the k nearest rows. It stops when no bucket that was not read
   has a range that can hold a nearer row.
5. **Delete.** The rows are found by a query, and their numbers go into the
   log and onto the list of deleted rows. Nothing else is written.
6. **A save point**, as in the key-value store: the open buckets of every
   projection are written, the table's list and the list of deleted rows are
   written and forced to disk, and the log is started again, empty.

## What needs Hai

- **This page.** Merging it agrees to the choices that Claude proposes.
- **The names of the two new crates**, `pli-columnar` and `pli-sql`. They
  are proposals until the first issue uses them.
- **One change to CI**, the last but one row of the issues: the job `perf`
  also runs the table workload. It touches `.github/`, so Claude writes it
  and it waits for Hai's word.
- **A fault in a skill script**, found on 2027-01-01 and not part of this
  milestone: `run.sh` of the skill `run-tests` keeps what cargo built in one
  Docker volume for every checkout, so a run in a second worktree can use
  the build of the first. Claude fixes it in a small pull request of its
  own.
- **Where queries over several columns go.** See below. They are in no
  milestone now.

The factory stays on release 1.1.0.

## The issues, in order

Each row becomes one GitHub issue. They are built in this order, one at a
time. Every issue names its end-to-end test in its "Done when" list. "Who"
is the factory unless the row says otherwise.

### The engine takes keys of any type

| # | GitHub | Issue | What it adds | End-to-end test |
| - | ------ | ----- | ------------ | --------------- |
| 1 | #106 | Key types | The trait `Key` and four key types: `u64`, a signed whole number, a floating-point number and text. For each: its order, and its bytes, written and read back the same on every machine. | Thousands of keys of each type from a fixed seed: written to bytes and read back, and sorted by the trait in the order a plain sort of the values gives. |
| 2 | #107 | Intervals of any key type | `Interval` takes a key type. | Intervals of each key type: contains and overlaps, checked against a direct comparison. |
| 3 | #108 | Buckets of any key type | `Bucket` and its entries take a key type. | A bucket of text keys and one of floating-point keys: fill, range, lookup. |
| 4 | #109 | The interval index for any key type | `IntervalIndex`, the IB-Tree, takes a key type. | 100,000 ranges of each key type from a fixed seed; searches checked against a comparison with every range. |
| 5 | #110 | The bucket file, version 3: the key type | The file names its key type and holds keys of any type. Versions 1 and 2 are still read, as `u64`. A file read with the wrong key type is refused. | A bucket file of each key type: written, read back, refused when damaged; the kept stores still open. |
| 6 | #111 | The log, version 2: the key type | A record holds a key of any type. Version 1 is still read. | A log of text keys: records added, read back, cut in the middle of the last record. |
| 7 | #112 | Open buckets in the engine, for any key type | The open buckets, with their owned ranges, the routing of a key and the split at the median, move from `pli-local` into the engine and take any key type. A range no longer needs "the next key above": it has a lowest key, or none. The key-value store uses the moved code and behaves as before. | Every end-to-end test of the key-value store passes unchanged, and a new one routes and splits text keys and floating-point keys. |

### The key-value store with any key type

| # | GitHub | Issue | What it adds | End-to-end test |
| - | ------ | ----- | ------------ | --------------- |
| 8 | #122 | Keys as text | Every key type has one text form, so that a key can be typed on a command line and printed in a line of output. | Thousands of keys of each type from a fixed seed: to text and back. |
| 9 | #123 | The store list, version 3: the key type | The list names the key type of the store and holds keys of any type. Versions 1 and 2 are still read. | A store is closed, its list is version 3, and it opens again; a list that names another key type is refused; the kept stores still open. |
| 10 | #124 | A store of any key type | `Store` takes a key type, with `u64` as before when none is named: put, get, delete, scan, save points and recovery after a crash. A store remembers its key type, and opening it with another is refused. | A store of text keys, one of floating-point keys and one of signed whole numbers: puts, deletes and scans checked against a sorted map, also after a drop without a close and a reopen. |
| 11 | #125 | The check of a folder, for any key type | `check` works on a store of any key type, and a function tells the key type of the store in a folder. | A store of text keys and one of floating-point keys: sound, then with a changed byte, then with a key outside the range of its file. |
| 12 | #126 | `pli` with a key type | A store is made with `--key-type`; later commands read the type from the store. Keys on the command line are read as that type. | A session of the program on a store of text keys, on one of signed whole numbers and on one of floating-point keys. |
| 13 | #127 | The performance program with a key type | `pli-bench --key-type`. | A small run for each key type; every exact count is checked against the run with `u64` keys. |

This stage has two rows more than the page had when Hai agreed to it: the
text form of a key and the check of a folder were parts of "A store of any
key type", and each is an issue of its own now, so that the change to
`Store` stays one piece of work.

### The nearest search on the key-value store

| # | GitHub | Issue | What it adds | End-to-end test |
| - | ------ | ----- | ------------ | --------------- |
| 14 | #135 | Distance, and the buckets nearest first | The distance between two number keys. The range index lists its buckets in the order of the least distance a key in them can have from a given key. | Ranges from a fixed seed: the order is checked against a direct computation for every range. |
| 15 | #136 | The k nearest keys | `Store::nearest`: the k keys nearest to a key, with their values. It reads buckets nearest first and stops when no unread bucket can hold a nearer key. A deleted key is never returned, and a key that was put again has its newest value. | A store with puts, deletes and puts again: every answer is checked against a sorted map, and the count of files read is below the count of all files. |
| 16 | #137 | `pli nearest` | The command `pli nearest`, for a store of number keys. | A session with `pli nearest` on signed whole numbers and on floating-point numbers; a store of text keys is refused. |
| 17 | #138 | The performance program runs nearest searches | `pli-bench` runs nearest searches and reports the files read for each. | A small run for each pattern and number key type; the exact counts are checked. |

This stage has one row more than the page had when Hai agreed to it: the
command of `pli` and the searches of the performance program are an issue
each.

### The table

| # | GitHub | Issue | What it adds | End-to-end test |
| - | ------ | ----- | ------------ | --------------- |
| 18 | #144 | The column file | In the engine: the rows of one bucket written column by column, with the row numbers, a table of where each column starts, and a checksum for each column. Chosen columns are read without reading the others. | A file of 29 columns: written, two columns read back, and the bytes read are counted; a damaged column is refused, and the others are still read. |
| 19 | #145 | A table and its description | The crate `pli-columnar`. A table is made on a folder from a description: the columns with their types, the projections, the indexed column of each. The rules of the model are checked. The description is a file in the folder; the folder has a lock. | Make a table, close it, open it: the description is back. Every broken rule is refused with its own message. |
| 20 | #146 | Insert rows | A row gets a row number and goes into every projection, into the open bucket that owns its indexed value. Rows with equal indexed values are all kept. A column that is not indexed may have no value for a row. Full buckets become column files. A projection can be read whole. | Rows from a fixed seed, many with equal indexed values: every projection read whole equals the rows that were inserted. |
| 21 | #147 | A range query | The rows of one projection whose indexed value is in a range, with chosen columns, in the fixed order. The index picks the files, and only the needed columns are read. The table counts the files and the column bytes it reads. | Queries of many ranges checked against a sorted list; a narrow query reads few files, and a query for 2 of 29 columns reads a small part of the bytes. |
| 22 | #148 | A table closed and opened again | The table's list: the column files of each projection with their ranges, the owned ranges, the next row number. Files are written under a temporary name first, and leftovers are removed. | Write, close, open, query everything; write more and open again; a damaged list is refused. |
| 23 | #149 | The log of a table | Every insert is in the log before it is confirmed. Save points. A table that was dropped without a close comes back with every confirmed row, in every projection or in none. The option to force each write to disk. | Rounds of inserts, a drop without a close and a reopen, checked against a list; one round with the end of the log cut off. |
| 24 | #158 | Delete rows | Rows are deleted by their numbers or by a range on an indexed column. The list of deleted rows is in the log and in a file of its own. Every query skips them. A row that was deleted and inserted again is a new row. | Inserts and deletes from a fixed seed: every query is checked against a list, also after a crash and a reopen; no column file changes. |
| 25 | #159 | Conditions on other columns | A query may add conditions on other columns of the same projection, with `=`, `<`, `<=`, `>` and `>=`, checked row by row. A row with no value in the column does not pass. The columns of the answer are read only from files in which a row passes. | Queries with one and with two more conditions, checked against a list; a query whose condition no row passes reads fewer bytes. |
| 26 | #160 | Count, sum, lowest, highest, average | Over the rows of a range query, with its conditions. Rows with no value are left out; over no row the count is 0 and the others are missing. Only the needed columns are read. | Every one of the five, over many ranges, checked against a direct computation; a count reads a small part of the bytes. |
| 27 | #161 | The nearest rows | The k rows of a projection whose indexed value is nearest to a value, for number columns, among the rows that pass the range and the conditions of the query. The search keeps only k rows at a time. | Answers checked against a sorted list, with ties and deleted rows; fewer files are read than there are. |
| 28 | #162 | Several threads on a table | Any number of threads query while one writes. A query sees the table of one moment, and holds no lock while it reads column files. | One thread inserts and deletes while four query; every answer is the table after some number of the writes. |
| 29 | #163 | What a failed write leaves | One rule for every write: an error means the table is unchanged, so the same call can be made again. A write is confirmed once it is in the log; a column file or a save point that cannot be written then is tried again before the next write. A folder that a stopped `create` left can be made into a table. | A folder in the place of a column file: the insert is confirmed, the next write fails and changes nothing, and after the folder is gone every row is there once. |
| 30 | #164 | The check of a table folder | Reads every file of the folder and reports damage, without changing anything. | A sound table has no problem; every kind of damage is reported. |
| 31 | #165 | Real crashes of a table's program | Nothing new in the table. | The test program is started as a child that writes to a table, and is killed at many moments; the table opens each time with the confirmed rows, and the check finds no problem. |
| 32 | #166 | The kept table, and the formats page | A small table folder is committed and read by every later build. `docs/file-formats.md` lists the files of a table folder. | The kept table is opened and queried on Linux, macOS and Windows. |

Every row has its issue. Three things differ from the page Hai agreed to.
The column file comes first, since the table is built on it. "Missing
values" is no row of its own: the column file has them from its first
version, so that the format needs no second one, and insert, the queries
and the sums each say what they do with a missing value. And row 29 is new:
the reviews of #145 and #146 showed that a caller could not tell from an
error whether a row was in the table.

### Using it

| # | Issue | What it adds | End-to-end test |
| - | ----- | ------------ | --------------- |
| 33 | `pli table`: make a table and look at it | Commands to make a table from a description and to print what it holds. | A session of the program. |
| 34 | Load a CSV file | `pli table load`: the first line names the columns. A line that cannot be read is reported with its number, and nothing of the file is loaded. | A file of a few thousand rows is loaded and queried; a file with a bad line changes nothing. |
| 35 | Queries and deletes from `pli` | Commands for a range query, a nearest search, the five sums, and a delete. Answers are printed as CSV. | A session with each command, and its output checked line by line. |
| 36 | SQL: `SELECT` | The crate `pli-sql`: a `SELECT` is read and run on a table. A statement that is wrong gets a message that names the place. | Statements checked against the same query made through the library; wrong statements and their messages. |
| 37 | SQL: `NEAREST` | The nearest search in a `SELECT`. | As above. |
| 38 | SQL: `CREATE TABLE`, `INSERT`, `DELETE` | The other three statements. | A table made, filled, queried and emptied in SQL alone. |
| 39 | `pli sql` | The command that runs one statement on a table folder. | A session of the program in SQL. |

### Measuring it

| # | Issue | What it adds | End-to-end test | Who |
| - | ----- | ------------ | --------------- | --- |
| 40 | The performance program with a table | `pli-bench` makes the taxi-shaped table in three projections, loads it, and runs range queries of the papers' widths and nearest searches. It reports rows a second, files read and column bytes read. The skill `run-bench` is brought up to date. | A small run; every exact count is checked against a value worked out in the test. | Factory |
| 41 | The table in the job `perf` | CI runs the table workload on every pull request, next to the three runs of today. | None: it changes CI. | Claude writes, Hai merges |
| 42 | First numbers | The numbers of the table and of the nearest search in this page, and `milestones.md`, the roadmap and `README.md` brought up to date. | None: it is a page. | Claude writes, Hai merges |

Rules that apply to every issue come from [`code-layout.md`](code-layout.md).
No crate gets a dependency from outside the workspace.

## What to expect from the numbers

- **A query for few columns of a wide projection** should read a small part
  of what the key-value store would read for the same rows. That is the gain
  of the layout by column, and the first thing to confirm.
- **Loading a table** writes every row once for each projection and once to
  the log, so it is slower for each row than the key-value store, and it
  still never merges.
- **Wide range queries** read about the files that hold the range, as in
  the key-value store after the faster checksum.
- **A nearest search for a small k** reads few files on keys that arrive in
  order, and many on random keys, where the ranges of the files overlap.
  The tuning of milestone 6 is what narrows them.

## Numbers so far

### The key types, after the second stage

`pli-bench --keys 200000`, once with each `--key-type`, on 2027-01-01, in
the factory's container on a Mac, while the factory was working on the same
machine. The counts are exact. The timings are one run each and rough; the
run with text keys was made twice and gave the same picture.

The counts are the same for all four key types: 200, 207 and 200 bucket
files for the sequential, the random and the drifting pattern, and 1.000,
16.023 and 1.004 files read for a lookup. The store on disk is 6.6 MB with
keys of 8 bytes and 9.8 MB with the text keys of the program, which are 20
bytes and a length.

| Key type | Lookups a second, sequential | Random | Drifting | A scan of 100 keys, sequential |
| -------- | ---------------------------- | ------ | -------- | ------------------------------ |
| `u64` | 17,128 | 1,041 | 17,093 | 71 µs |
| `i64` | 17,356 | 1,081 | 15,573 | 72 µs |
| `float` | 16,006 | 1,004 | 14,453 | 78 µs |
| `text` | 4,940 | 306 | 4,524 | 254 µs |

- **The three number key types cost the same.** The engine written once for
  any key type is as fast for `u64` as the engine written for `u64` was:
  about 18,000 lookups a second before the first stage, on the sequential
  pattern.
- **Text keys are about 3.5 times slower to read**, in lookups and in scans,
  though the files are only 1.5 times larger. A lookup reads one whole
  bucket file of 1,000 entries, and each text key of it becomes a `String`
  of its own: memory is taken for it and its bytes are checked to be UTF-8.
  That is the likely cause; it is read from the code and not yet measured.
  Loading is less touched: 500,000 to 600,000 puts a second against 650,000
  to 700,000.
- **What follows from it.** For the key-value store this goes on the list of
  the tuning milestone: find a key in a bucket file without building every
  key of the file. For the table, the column file of this milestone is
  written so that a query compares the bytes of a text key in place and
  builds a `String` only for the rows of its answer.

### The nearest search, after the third stage

`pli-bench --keys 200000`, with `u64` keys, on 2027-01-01, in the factory's
container on a Mac, with nothing else running. 100 searches for the 10
nearest keys in each pattern. The counts are exact; the timings are the
average of one run, and a second run gave the same picture.

| Pattern | Bucket files | Files read for a search | For a scan of 100 keys | A search | A scan |
| ------- | ------------ | ----------------------- | ---------------------- | -------- | ------ |
| sequential | 200 | 1.02 | 1.12 | 201 µs | 78 µs |
| random | 207 | 16.17 | 16.14 | 4,831 µs | 1,033 µs |
| drifting | 200 | 1.02 | 1.14 | 213 µs | 77 µs |

- **A search reads as few files as a narrow scan.** On keys that arrive in
  order it reads one file of 200, and stops. On random keys the ranges of
  the files overlap, so it reads about 16, as a lookup and a scan do; the
  tuning of milestone 6 is what narrows them.
- **A search takes 2.5 to 5 times as long as a scan that reads the same
  files.** The time is not in reading files. The likely cause, read from the
  code and not yet measured: a search keeps every entry of every file it
  reads as a candidate, and works out the distance of the k-th candidate
  again before each file, where a scan keeps only the entries in its range.
  It goes on the list of the tuning milestone, and the nearest rows of the
  table are written with it in mind.

## Left for later

- **Queries over several columns with an index**: a range on several
  columns at once, and the k nearest rows to a point in a few columns. Hai
  asked for both on 2026-12-28, and on 2027-01-01 moved them out of this
  milestone, to be thought through on their own. Two ways were named:
  several indexes, matched by row number, which is the papers' own
  structure; and one index on a key worked out from the columns, such as a
  Z-order key, which mixes the bits of the columns into one number. The row
  number of this milestone serves the first way. They are in no milestone
  yet.
- **The interval tuning of LDI and the merging of Min-Max**: milestone 6.
- **The comparison with a columnar database**, DuckDB as the candidate, on
  the real taxi data: milestone 5.
- **Changing one column of a row**, columns of one row fetched from another
  projection, a column in two projections, and a projection with all
  columns.
- **`JOIN`, `GROUP BY`, `ORDER BY` and `OR`** in the SQL.
- **Compression** of a column.
- **A nearest search on text**, and more column types, such as dates.
- **Writes of several threads put into the log together**, for a table.

## How it is run

As in milestones 1 to 3: one issue at a time, through the mini factory,
which merges each one once its checks, its review and CI have passed. The
run stops at the first issue that fails or ends as a draft. A small finding
of the reviewer goes back to the factory without asking.

The issues are written stage by stage, not all at once: the issues of a
stage are written when the stage before it is built, so that each names the
functions and files that are really there.

## When it is done

- All issues of the tables above are closed.
- A table with three projections can be made, loaded from a CSV file,
  queried by range and for the nearest rows, and emptied, from Rust, from
  `pli` and in SQL, on Linux, macOS and Windows.
- The key-value store takes the four key types and has the nearest search.
- This page has the first numbers, and [`milestones.md`](milestones.md), the
  roadmap and `README.md` are up to date.
