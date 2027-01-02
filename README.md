# DB_Implementation

Research code for write-optimized, approximately sorted indexing: data is
grouped into buckets whose key ranges are nearly sorted, the buckets are
written out as they fill, and an interval B-tree over the bucket ranges
replaces the sort-merge phase of an LSM tree.

## Papers

| Paper | Venue | DOI |
| --- | --- | --- |
| PLI: Augmenting Live Databases with Custom Clustered Indexes | SSDBM 2017 | [10.1145/3085504.3085582](https://doi.org/10.1145/3085504.3085582) |
| PLI+: Efficient Clustering of Cloud Databases | Distributed and Parallel Databases, 2018 | [10.1007/s10619-018-7252-2](https://doi.org/10.1007/s10619-018-7252-2) |
| On Lowering Merge Costs of an LSM Tree (Min-Max) | SSDBM 2021 | [10.1145/3468791.3468820](https://doi.org/10.1145/3468791.3468820) |
| LDI: Learned Distribution Index for Column Stores | IEEE BigData 2021 | [10.1109/BigData52589.2021.9671318](https://doi.org/10.1109/BigData52589.2021.9671318) |

The publisher PDFs are not redistributable, so they are kept out of the
repository (`/*.pdf` and `papers/` are ignored).

## Layout

| Folder | Contents |
| --- | --- |
| `engine/` | Rust crate `pli-engine`, the storage engine of the key-value stores in the roadmap. So far it holds the key `Interval` type, a range of keys of any key type, closed at both ends, and the `Bucket`, where entries wait in memory in arrival order, up to a capacity, before they are written to disk, with keys of any key type (a `Bucket` that names no key type is one of `u64` keys), and the bucket file: `write_bucket_file` writes a bucket of any key type to a file once, under a temporary name in the same folder, the name of the file with `.tmp` at its end (`BUCKET_FILE_TEMPORARY_SUFFIX`), and renames it to its real name when it is complete and closed, so a failure on the way leaves no file under the real name, and `read_bucket_file`, which is told the key type it expects as a type parameter, reads it back as a bucket of that key type or refuses a file that is damaged. An entry of a bucket is a put with a value, or a delete with no value, which says that the key is gone; `Bucket::get` returns the newest entry of a key, so the caller can tell a put, a delete and no entry apart. The file has a marker, a format version, the key type of the file, the entries and a CRC-32 checksum. Files are written in format version 3, in which one byte after the format version names the key type, the number `KeyType::tag` gives, and the key of an entry is the bytes `Key::write_to` writes; a version 2 file, from before a file named its key type, in which every entry says whether it is a put or a delete, and a version 1 file, from before a key could be deleted, with every entry a put, are still read, as files of `u64` keys. A file read as another key type than its own is refused with `BucketFileError::WrongKeyType`, which holds the key type of the file and the one that was expected, a file that names a key type the code does not know with `UnknownKeyType`, and a file with a key whose bytes are not a key, text that is not UTF-8 or the bits of a "not a number", with `BadKey`; the checksum is checked before any key is read, so a damaged file is reported as damaged. `read_bucket_file_key_type` reads only the start of a file and returns its key type. The function `crc32` is public, so the stores use the same checksum for their own files. The engine also holds the column file, a second kind of bucket file, for the table of milestone 4, which writes its full buckets as column files. It keeps the rows of one bucket of a projection of a table in one file, laid out by column: all values of one column together, then the next column, so a query that needs two columns of twenty-nine reads two. A `ColumnType` is `Int`, `Float` or `Text`, with `tag`, 1, 2 and 3, `from_tag`, and `name` and `from_name` with the names `int`, `float` and `text`. A `Column` is the values of one column for the rows of one file: an `i64`, an `f64` or text for each row, or no value for a row, a missing value. `Column::from_ints`, `from_floats` and `from_texts` make one from a list of values, `column_type` and `rows` say its type and its number of rows, and `value` gives the value of a row as a `ColumnValue`, which borrows a text and does not copy it. A text column keeps its texts as one run of bytes with the place where each starts, and holds no `String` for each row. `write_column_file` takes a path, the row numbers of the rows, a `u64` each, and the columns, and writes the file under a temporary name first, the name with `.tmp` at its end (`COLUMN_FILE_TEMPORARY_SUFFIX`), and renames it, as `write_bucket_file` does; columns with another number of rows than there are row numbers are refused with an error and nothing is written. The format, version 1, with the marker `PLICOLMN`, is described at the top of `engine/src/column_file.rs`: after the header comes a directory with one line for the row numbers and one for each column, with the type of the column, where its part starts, how many bytes it has and the CRC-32 of those bytes; the header and the directory have a CRC-32 of their own; then come the parts. `open_column_file` reads the header and the directory only, checks their checksum and gives a `ColumnFile`, which says its `rows`, its `column_count` and the `column_type` of each column. `read_row_numbers` and `read_column` read one part by itself: only the bytes of that part are read from the file, its checksum is checked, and reading a text column takes memory a fixed number of times, not once for each row. `bytes_read` says how many bytes of the file were read so far. A `ColumnFileError` is `Io`, `BadMarker`, `UnknownVersion`, `Truncated`, `ChecksumMismatch` with the part it belongs to as a `ColumnFilePart`, the header, the row numbers or a column by its position, `UnknownColumnType`, `NotUtf8` or `WrongContent`, for a part whose content does not fit the number of rows. A damaged part does not stop the reading of the other parts. The column file does not know which column is the indexed one and holds no key range: the table will keep both. `crc32` takes 8 bytes of its input in one step, with 8 tables of 256 numbers each that the compiler works out from the polynomial, and the bytes left at the end one at a time; it gives the value that working through the input one bit at a time gives, so no file format changed with it. It also holds the `IntervalIndex`, which records the key interval of each bucket under its `BucketId` and lists the buckets whose interval overlaps a given one, in ascending order of id. Inside it is an interval B-tree in memory, the IB-Tree of the papers: the entries are in the leaves, ordered by the low end of their interval, and every node above the leaves keeps, for each child, the lowest low end and the highest high end below it. A search skips a child whose highest high end is below the searched range and stops once the low ends are above it, so a narrow search looks into few nodes. A node holds up to 32 entries, the constant `NODE_CAPACITY`, and a node that gets more is split, so the tree stays balanced. The index takes keys of any key type: `IntervalIndex<K>` holds intervals of keys of a type `K` that is a `Key`, and `IntervalIndex` alone is `IntervalIndex<u64>`; `insert` takes an `Interval` of that key type and a `BucketId`, and `search` a reference to one. The tree is the same for every key type, and its nodes hold keys of type `K`. For the key types that are numbers, those that are a `NumberKey`, the index also gives its buckets nearest first: `nearest_first` takes a key and returns an iterator, `NearestFirst`, over every bucket of the index, each as its `BucketId` with the `distance_to` of its interval, the least distance a key of the interval can have to the given key, in ascending order of that distance; buckets at the same distance come in ascending order of id, and a bucket that was inserted with several intervals is given once, with the least of their distances. The iterator works through the tree from the top and puts off the children that are further away: it does not look into a child before it has given every bucket that is nearer than any bucket below that child can be, so taking only the first few buckets looks into few nodes. `Store::nearest` of `pli-local`, the search for the k nearest keys, reads its bucket files in this order. The crate also holds the log, a file that records are added to the end of: a `LogRecord<K>` is a put (key, sequence number, value) or a delete (key, sequence number), with a key of any type `K` that is a `Key`, and `LogRecord` alone is `LogRecord<u64>`; `LogWriter` and `LogContents` take the key type the same way. `LogWriter::open` creates a log file or opens one to add to it, `append` adds a list of records with one write to the file, and `sync` forces the file to disk. `read_log` is told the key type it expects, as a type parameter, and returns a `LogContents`: every complete record in order, whether the file ended with a damaged or half-written part, and how many bytes of the file are good. The file starts with a marker, a format version and, in version 2, one byte for the key type of the file, and every record carries its own length and a CRC-32 checksum, all numbers of fixed size and little-endian; the key of a record is the bytes `Key::write_to` writes. A new log is made as version 2. A log of version 1, from before a log named its key type, is still read, as a log of `u64` keys, and `LogWriter::open` keeps it as version 1 and adds records to it, because a record of a `u64` key has the same bytes in both versions; `clear` makes it a file of version 2. A log that is read or opened as a log of another key type than its own is refused with `LogError::WrongKeyType`, which holds both key types, and a log that names a key type the code does not know with `LogError::UnknownKeyType`; neither changes the file. A record whose checksum matches and whose key cannot be read ends the log like a record whose checksum does not match. Both versions are described at the top of `engine/src/log.rs`. Reading stops at the first record that is cut short or whose checksum does not match, and leaves it and everything after it out; that is not an error, it is how a crash in the middle of a write looks. A file that ends inside its header is an empty log with a damaged end. Reading fails with a `LogError` when the file cannot be read, when the marker is wrong and when the version is unknown. The writer, when it opens a log with a damaged end, first cuts the file back to its good length, so new records follow the last complete one. When a write to the file fails, with a full disk for example, `append` returns the error and cuts the file back to where it ended before, so nothing of the failed list stays and the next list follows the last complete record; when the file cannot be cut back either, the writer refuses every later list with an error until the log is opened again. `LogWriter::file_len` is the length of the log file in bytes, and `LogWriter::clear` starts the log again, empty, as version 2: every record is cut off and the file keeps its header. The portable store writes its log with this. The crate also holds the key types of milestone 4, in `engine/src/key.rs`, which `Interval`, `Bucket`, `IntervalIndex` and the bucket file use so far: `Interval<K>` is a range of keys of any type `K` that is a `Key`, and `Interval` alone is `Interval<u64>`. `Interval::new(low, high)` takes two keys and returns `None` when `low` is above `high`; `low` and `high` return a reference to the key, `contains` takes a reference to a key and `overlaps` a reference to an interval of the same key type. An interval is `Copy` when its key type is. `Bucket<K>` and its `Entry<K>` take the same key types, and `Bucket` alone is `Bucket<u64>`: `insert` and `delete` take a key, `get` takes a reference to a key, `Entry::key` returns a reference to the key, and `interval` returns an `Interval` of the same key type. The bucket file takes the same key types: `write_bucket_file` takes a `Bucket<K>` and `read_bucket_file::<K>` returns one. The store list takes the same key types: it names the key type of its store and holds keys of any of them. The key-value store takes the same key types: `Store<K>` in `local/` is a store of keys of any of them. The trait `Key` says what a key type must offer: a total order, a constant `TYPE` that names its `KeyType`, `write_to`, which adds the bytes of a key to a `Vec<u8>`, and `read_from`, which reads a key from the start of a slice of bytes and returns it with the number of bytes it took. `KeyType` has the four values `U64`, `I64`, `Float` and `Text`, with `tag`, the number a file stores for a type, 1 to 4, and `from_tag`, and with `name`, which is `u64`, `i64`, `float` or `text`, and `from_name`. `Key` is implemented for `u64` and `i64`, 8 bytes in little-endian byte order, for `FloatKey`, the 8 bytes of the bits of its `f64`, and for `String`, its length in bytes as a `u32` and then its bytes in UTF-8. A key also has one text form, for a command line and a line of output, which `check` of `pli-local` uses for the keys of its `Problem::KeyOutsideRange` and which is never written into a file: `Key::to_text` gives it and `Key::from_text` reads it, and returns `None` for text that is not a key of the type. For `u64` and `i64` the text is the number in decimal digits, and `from_text` accepts what `str::parse` of the type accepts; for `FloatKey` it is what `{}` gives for the `f64`, the shortest digits that give the same number back, `inf` and `-inf` for the infinities, and `from_text` accepts what `str::parse` of `f64` accepts, returns `None` for "not a number" and reads `-0` as the key `0`; for `String` it is the key itself, and `from_text` never returns `None`. For every key, `from_text` of its `to_text` gives the same key back. `FloatKey::new` refuses "not a number" and turns `-0.0` into `0.0`, so that two equal keys have equal bytes; `FloatKey::get` gives the number back; its order is the order of the numbers, from negative infinity to positive infinity. Text keys are ordered by their bytes. The trait `NumberKey` is a `Key` with a distance: a type `Distance`, which has a total order, and a function `distance`, which gives the distance between the key and another key of the same type. The distance of a key to itself is the lowest, it is the same in both directions, and a key further away never has a lower distance. `NumberKey` is implemented for `u64` and `i64`, where the distance is the exact difference, a `u64`, so that from the lowest to the highest `i64` it is `u64::MAX`, and for `FloatKey`, where it is a `FloatKey`: the difference of the two numbers, never below zero, 0 for two equal keys, also two equal infinities, and infinite from an infinity to every other key. Text keys have no distance. `Interval::distance_to`, for an interval of a `NumberKey`, takes a key and gives the least distance a key of the interval can have to it: the distance of the key to itself when the interval contains it, and otherwise its distance to the nearer end. `read_from` fails with a `KeyError`: `Truncated` when the slice ends too early, `NotUtf8` for text that is not UTF-8, and `NotANumber` for the bits of a "not a number"; the bits of `-0.0` are read as the key `0.0`. `OpenBuckets<K>` keeps the open buckets of a store or of a projection of a table, with keys of any key type (an `OpenBuckets` that names no key type is one of `u64` keys): `new` takes the highest number of open buckets and the capacity of each, and starts with one open bucket that owns every key. The owned ranges are described without arithmetic on keys: every open bucket but the first has a start, its lowest key, and owns the keys from its start up to the key below the start of the next; the first owns every key below the start of the second, and the last every key from its start up. So the ranges never overlap and always cover every key, for every key type. `owner` gives the position of the bucket that owns a key. `put` and `delete` add an entry to that bucket, and when that fills it they hand the full bucket to the caller; then, while there are fewer open buckets than the highest number, the range is split in two, and otherwise the bucket starts empty again with the same range. The split: with the keys the bucket held in ascending order, the upper half starts at the key in the middle, the upper one of the two when their number is even, or at the lowest key above it when the key in the middle is the lowest key, and a bucket whose keys are all equal is not split. `add_put` and `add_delete` add an entry and leave a full bucket in its place, `bucket` and `buckets` show the buckets, and `take_and_split` hands one out and splits its range; the store works this way, so that a reader finds a full bucket until its file is complete. `take` hands a bucket out without a split, and `take_all` hands out every bucket that holds entries, for a save point. `starts` gives the starts, and `from_starts` makes the open buckets again from them, for a store that is opened again, also when there are more starts than the highest number now allows; then no range is split any further. `count`, `max_open` and `capacity` give the numbers. |
| `local/` | Rust crate `pli-local`, the portable key-value store: `Store<K>`, a store that takes a key type `K`, one of the four key types `u64`, `i64` (signed whole numbers), `FloatKey` (floating-point numbers) and `String` (text), with `open`, `open_with`, `open_existing`, `open_existing_with`, `put`, `delete`, `get`, `scan`, `nearest` for the three key types that are numbers, `counts`, `stats` and `close`, the functions `check`, with its `Problem`, and `key_type`, its `Error`, and `Options` with `bucket_capacity`, the number of entries a bucket holds (1000 by default), `max_open_buckets`, the highest number of open buckets (16 by default), `max_log_bytes`, the size of the log in bytes past which the store makes a save point by itself (64 MiB by default), and `sync_writes`, whether a `put` or a `delete` forces the log to disk before it returns (off by default). `Store` alone, where a type is written, is `Store<u64>`, so a store that names no key type is one of `u64` keys; where a store is opened the type is named, as in `Store::<String>::open(folder)`, unless the keys that are put say it. `put` and `delete` take a key, `get` takes a reference to one, and `scan` takes an `Interval<K>` and returns the keys as `K`. A new store gets the key type of the `Store` that made it, and writes its log, its store list and its bucket files with that key type; a store keeps its key type, and every function that opens a store refuses a folder whose store has another one with `Error::WrongKeyType`, which holds the key type of the store and the one it was opened with, and changes nothing in the folder. Everything else is the same for every key type: save points, the log and recovery after a crash, the lock on the folder, writer and reader threads, the leftover files and the counts. The store has several open buckets in memory, and each owns a part of the key space: the owned ranges never overlap and together cover every key. A new store has one open bucket that owns every key. Every entry gets the next sequence number and goes into the open bucket that owns its key. A full bucket is written into the store's folder as one bucket file named by its bucket id (`bucket-000001`, `bucket-000002`, ...), under the temporary name `bucket-000001.tmp` until it is complete, and the range of the keys it really holds, not the range it owned, goes into an `IntervalIndex`. Then, while the store has fewer open buckets than `max_open_buckets`, the owned range is split in two at the median of the keys the bucket held, and two empty open buckets take the halves; the upper half starts at the median, the upper of the two middle keys when their number is even, or at the next key above it when the median is the lowest key, and a bucket whose keys were all equal is not split. At the limit the bucket starts empty again with the same range. The store keeps its open buckets in an `OpenBuckets` of `pli-engine`, which sends a key to its owner and splits a range; the store list holds the starts of the open buckets, the lowest key of every open bucket but the first, as `OpenBuckets::starts` gives them, and the open buckets are made again from them when it is read. So the bucket files get narrow key ranges, and a lookup reads few of them. With `max_open_buckets` set to 1 there is one open bucket and the buckets fill one after the other. `get` looks in the open bucket that owns the key and in the bucket files the index names for the key, and returns the value with the highest sequence number, so a key that is put again returns its newest value, wherever the old and the new one are. `delete` is written like a put: an entry that says "this key is gone" gets the next sequence number and goes into the open bucket that owns the key, and it can fill that bucket, which is then written to disk; no bucket file is changed. `get` returns nothing for a key whose newest entry is a delete, and `scan` leaves such a key out, wherever the entries are and after `close` and `open`; a put after a delete brings the key back with the new value, and deleting a key that was never put, or deleting it twice, is not an error. `scan` takes an `Interval` of keys, both ends included, and returns the entries whose keys are in it as pairs of key and value, sorted by key, one per key with its newest value; it reads the open buckets and the bucket files the index names for the range, and a range with no keys gives an empty list. `nearest` takes a reference to a key and a number k and returns the k keys of the store nearest to that key, each with its value, as `scan` returns its keys and values: `store.nearest(&40, 3)?` on a store that holds the keys 10, 38, 42, 45 and 90 gives the keys 38, 42 and 45, in this order. The nearest key comes first, and of two keys at the same distance the lower one, so the key itself, when it is in the store, is the first; a deleted key is never in the answer, a key that was put again has its newest value, a store with fewer than k keys gives all of them, and a k of 0 gives an empty list. The distance is `NumberKey::distance` of `pli-engine`, so `nearest` is there for a store of `u64`, `i64` or `FloatKey` keys only: two texts have no natural distance, and a call on a store of `String` keys does not compile. The search takes one view of the store, as `scan` does: under the store's lock it copies the entries of the open buckets that can matter, going outwards from the open bucket that owns the key until it has k keys there and the next open bucket is further away than the last of them, and takes the index of the bucket files as it is at that moment; then it gives the lock back and reads the bucket files in the order `IntervalIndex::nearest_first` gives them, the file whose key range is nearest first. It stops as soon as it has k keys and the next file is further from the key than the last of them, so a search for a few keys reads a few files: every bucket file that holds an entry of a key has a range that is not further away than that key, so once every file up to the distance of the k-th key is read, the newest entry of every key that near is known, a delete too. When the answer has k keys, no file was read whose range is further from the key than the last key of the answer. An error reading a bucket file is returned as `scan` returns it. `counts` returns a `Counts` with counts since the store was opened: the bucket files read by `get`, the bucket files read by `scan`, `files_read_by_nearest`, the bucket files read by `nearest`, the bucket files on disk, the records of the log that `open` applied, `log_written_to`, the times the log was written to for a `put` or a `delete`, and `log_forced_to_disk`, the times the log was forced to disk for one. With one thread each of the two is at most the number of writes; when several threads write at once, the writes that wait together share one write to the log and one forcing, so both are lower. The crate exports `Interval`, `Key`, `KeyType`, `FloatKey` and `NumberKey` from `pli-engine`, so a user of the store needs only `pli-local`. An old value stays on disk until buckets are merged in a later milestone, and so do the values of a deleted key and the delete entry itself: the space of a deleted key is not given back before that. The store survives a crash of its program. Its folder holds one more file, the log, `store-log`, written with the log of `pli-engine`. A `put` or a `delete` first adds its record to the log, with one write to the file, and only then changes the store in memory and returns; when the log cannot be written, the call returns the error and the store is unchanged. A save point makes the folder complete without the log: every open bucket that holds entries is written as a bucket file, the bucket files written since the last save point are forced to disk, the file `store-list` is written and forced to disk, then the folder itself, and then the log is started again, empty. On Windows a folder cannot be forced to disk, and that step is left out there. `close` is a save point, and the store makes one by itself when a write leaves the log larger than `max_log_bytes`. Dropping a store makes no save point: it is the same as a crash. The file `store-list` holds a marker, a format version, the key type of the store, the next bucket id, the next sequence number, every bucket file with its id and key range, the number of open buckets and the start of each but the first, and a CRC-32 checksum, all numbers of fixed size and little-endian and every key in the bytes `Key::write_to` writes; the format, version 3, is described at the top of `local/src/store_list.rs`. In the code the list is a `StoreList<K>` for any key type `K`; a store writes its own key type. A list of version 1 or 2, from before the list named its key type, is still read, as a list of `u64` keys, and the owned ranges of version 2 become starts. The list is written under the temporary name `store-list.tmp` and renamed to `store-list` when it is complete, which replaces the list of the save point before as a whole. So a crash never leaves a half-written bucket file or list under a real name. The list is written only at a save point: when a full bucket is flushed, the entries of the other open buckets are still in memory only, so the log cannot be cut at a flush. Between two save points the folder therefore holds bucket files that the list does not name, and their entries are all in the log. `open` loads the list and reads the log. Of a bucket file the list names it reads only the start, for the key type: a store writes its bucket files and its list in version 3 and its log in version 2, all with its own key type, and a bucket file with another key type than the store is a file it cannot use: `open` fails with `Error::UnusableBucketFile`, which names the file, and changes nothing. Then it removes the bucket files that the list does not name and the temporary files a write that did not finish left, `store-list.tmp` and the files named as a bucket file with `.tmp` at the end, and no other file; only names the store itself gives a bucket file are removed. Then it applies every complete record of the log whose sequence number is not below the next sequence number in the list, in order, exactly as `put` and `delete` would, without adding it to the log again, so full buckets are written to disk again as they were; `Counts::log_records_applied` is the number of these records. The log is kept and new records follow it, after a damaged or half-written end, which was never confirmed, is cut off. So the store gets its open buckets with the owned ranges and the entries they held, keys are routed as before, and bucket ids and sequence numbers go on where the store stopped; no bucket id is used twice. A folder with a log and no list is a store that stopped before its first save point: it opens, and holds what the log holds. A folder with a list and no log is a store closed by the code before the log: it opens as a closed store. The owned ranges of a store are kept also when there are more of them than `max_open_buckets` allows at the reopen; then none is split further. A list written before the store had several open buckets (format version 1) still opens, as one open bucket that owns every key. A `max_open_buckets` of 0 is an error, as a `bucket_capacity` of 0 and a `max_log_bytes` of 0 are. `open` on an empty or missing folder makes a new store, and so does `open` on a folder that holds only temporary files. `open` returns an error, each with its own message, and changes nothing in the folder when the folder holds a store of another key type than the one it is opened with (`Error::WrongKeyType`, whose message is one line that names both key types): the list and the log both name that key type, or the one of the two that is there does, which is the log for a store that stopped before its first save point; when the log has a wrong marker or an unknown version, names another key type than the list of the store does or names a key type the code does not know (`Error::Log`), when the folder holds bucket files but neither a list nor a log, which is a store of the earlier format that was not closed (`Error::MissingList`), when the list is damaged, cut short or of an unknown version, names another key type than the log of the store does (`StoreListError::WrongKeyType`, which holds the key type of the file and the one that was expected), names a key type the code does not know (`StoreListError::UnknownKeyType`) or has a key whose bytes cannot be read (`StoreListError::BadKey`), all as `Error::StoreList`, and when the list names a bucket file that is missing; files are removed only after the list and the log have been read without an error. What is safe: a write that returned is in the log and survives the program ending in any way. Without `sync_writes` the record has been handed to the operating system but not forced to disk, so a power cut can still lose the last writes. With `sync_writes` a `put` or a `delete` returns only after the log has been forced to disk with its record in it, so a confirmed write survives a power cut too; see [How safe a confirmed write is](#how-safe-a-confirmed-write-is-sync_writes). After a save point the data is forced to disk under both settings. With `sync_writes`, `open` also forces the store's folder to disk, and the folder above it when it created the folder, so the name of the log file lasts, and it makes a save point when the log held a record, so no new write depends on log records of an earlier store; after a forcing that failed, every later `put` and `delete` returns `Error::LogNotForced` until the store is closed or opened again. One program per store folder: `open` takes a lock on the folder, an exclusive lock held by the operating system on the file `lock` in the folder, with `File::try_lock` of the standard library, and it takes it before it reads, removes or writes anything else in the folder. A second `open` of a folder that is open, from the same program or from another, does not wait: it fails at once with `Error::InUse`, whose message says that the store is in use, and it changes nothing in the folder. The lock is released by `close`, when the store is dropped, and by the operating system when the program ends in any way, a crash included, so a lock is never left behind. The file `lock` holds no data: it is empty, nothing is written to it or read from it, and it is never removed. A failed `open` changes nothing in the folder except that the file `lock` may now exist. `open_existing` opens a store only if it is there: a folder holds a store when it has a list, a log or a file with the name of a bucket file, and on a folder that is missing or holds none it fails with `Error::NoStore` and creates nothing, the file `lock` included; `open_existing_with` does the same with `Options`. `stats` returns a `Stats` with what the store holds now: the bucket files on disk, the bytes of every file in the folder added up, the open buckets, the entries that wait in memory, the size of the log in bytes and the next sequence number. `check` takes a folder and checks the store in it for damage without opening it, a store of any key type: it finds the key type of the store as `key_type` does, in the list or, with no list, in the log, and as `u64` when neither tells one, and reads the list, every bucket file and the log as files of that key type, and returns a list of `Problem`s, empty for a sound store. A problem is a checksum that does not match (`ChecksumMismatch`), a file that is cut short (`CutShort`), a bucket file the list names that is missing (`MissingBucketFile`), a bucket file with a key outside the range the list gives for it (`KeyOutsideRange`, once for a file, with the first such key and the two ends of the range, `low` and `high`, all three as text, as `Key::to_text` gives them; in the printed line a control character of a text key is its escape, `\n` for a line break, so a problem is always one line), a log that ends with a damaged or half-written record (`DamagedLogEnd`), bucket files with no list of them, when the log does not hold every entry of these bucket files or is missing (`MissingList`; a store that stopped before its first save point has no list either, but its log holds every entry, and it is sound), and a file that cannot be used for another reason, such as a wrong marker, an unknown version or a bucket file or a log of another key type than the list of the store names, with both key types in the reason (`Unusable`); each is printed as one line that starts with the name of the file. A bucket file that the list does not name is read too. `check` changes nothing in the folder: it cuts no log, removes no file and does not create the file `lock`; when that file is there it takes the lock while it reads, so on a store that is open it fails with `Error::InUse`, and on a folder with no store with `Error::NoStore`. `key_type` takes a folder and returns the `KeyType` of the store in it, which a program needs before it can open a store it did not make: the key type the list names, whose file is read whole but of which only the start is judged, the marker, the version and the key type, and not the checksum; the one the log names when the folder has no list; and `u64` for a list or a log of a version that names no key type. On a folder with no store it fails with `Error::NoStore`, as `Store::open_existing` does, on a list or a log it cannot read with the error of that file (`Error::StoreList`, `Error::Log`), and on bucket files with neither a list nor a log with `Error::MissingList`. It changes nothing in the folder and takes no lock, so it also tells the key type of a store that is open. One store can be shared between threads: `put` and `delete` take `&self`, as `get`, `scan`, `counts` and `stats` do, and `Store` is `Send` and `Sync`; only `close` takes the store itself. Any number of threads may call `get`, `scan` and `counts` while others call `put` and `delete`. Any number of threads may call `put` and `delete` at once too. The store lines the writes up and applies them one at a time, never in parallel: each write gets its own sequence number, and the order of the sequence numbers is the order of the records in the log, the order the writes are applied in memory, and the order after a recovery. The writes of one thread keep their order, and between threads the order is the one in which the store took the writes. The writes that wait while another write is being added to the log go into the log together: one write to the file for all of them, and with `sync_writes` one forcing to disk for all of them, which is what keeps the store fast with many writers. A group never holds more writes for one open bucket than the bucket has room for, so that a full bucket is written to disk before the log takes another record for it; the writes behind that point are the next group. A call returns only when its own record is in the log, forced to disk if the option is on, and applied to the store, and a write that failed returns its error to its own caller. Readers are not held up by the writers in line. A `get` or a `scan` returns what the store held at one moment between the start of the call and its return: it never sees half of a write, and a scan is exactly what the first `m` writes give, for some `m`. A reader keeps the store's lock only while it copies what it needs from memory, the entries of the open buckets and the names of the bucket files, and reads the bucket files without the lock, so it does not hold up the writer; the writer adds to the log and writes bucket files without locking the readers out. Full buckets are flushed, ranges are split and save points are made while readers are at work. Only the standard library is used for this. The section "Threads" in the documentation of `Store` says all of it. |
| `columnar/` | Rust crate `pli-columnar`, the portable columnar database, as far as it is built: a table is made on a folder from a description, closed, and opened again, rows are inserted into it, a projection of it is read back whole, and a range query, a `Query` given to `Table::select`, gives the rows of one projection whose indexed value is in a range, with the columns the query names, and a query may add conditions on other columns of its projection, each a `Comparison` with a value, which are checked row by row on what the index returned; rows are deleted, by their row numbers or by a `Query`, and every query leaves them out; `Table::aggregate` computes a list of `Aggregate` over the rows a `Query` selects, a count, and the sum, the lowest, the highest and the average of a column, and reads only the columns that are needed; a table that is closed is opened again as it was, with every row, and so is a table that was dropped without a close or whose program crashed, from its log. A `Description` describes a table: its columns (`TableColumn`), each with a name and a `ColumnType` of the engine, `int`, `float` or `text`, in a fixed order, and its projections (`Projection`), the groups of columns that are stored together, each with a name, the names of its columns and the name of its indexed column. `Description::new` checks the rules and returns a `DescriptionError` that names the rule that is broken and the name that breaks it: a table has at least one column and at least one projection; every column is in exactly one projection; every projection has exactly one indexed column, which is one of its own columns; no two columns and no two projections have the same name; a projection names no column the table does not have; and a name is 1 to 64 characters, of ASCII letters, digits and `_`, and does not start with a digit. `Table::create` takes a folder and a `Description`, makes the folder when it is missing, and writes the description into it as the file `table-description`; it fails, and changes nothing, on a folder that already holds a table (`Error::TableExists`) or anything else (`Error::FolderNotEmpty`). `Table::open` opens the table of a folder, and fails with `Error::NoTable`, creating nothing, on a folder that is missing or holds no table. `Table::description` gives the description back, equal to the one the table was made with, and `Table::close` closes the table. The file `table-description` has the marker `PLITABLE`, the format version 1, the columns and the projections, and a CRC-32 of every byte before it at its end, with every number little-endian and every name as its length and its bytes in UTF-8; it is written under the temporary name `table-description.tmp` first and renamed. `Table::open` refuses a file with a wrong marker, an unknown version, a wrong checksum, a cut end, or a content that breaks a rule of a description, each with its own `DescriptionFileError` inside `Error::DescriptionFile`. A table holds a lock on its folder from `create` or `open` until it is closed or dropped, as a store does: an exclusive lock of the operating system on the empty file `lock`, taken with `File::try_lock`, so a second `open` of the folder, in the same program or in another, fails with `Error::InUse` and reads and changes nothing. A `Value` is the value of one column of one row: `Int` with an `i64`, `Float` with an `f64`, `Text` with a `String`, or `Missing`. `Table::insert` takes the values of one row, in the order of the columns of the description, and returns the row number of the row; row numbers start at 1 and go up by one. `Table::insert_rows` takes a list of rows, checks all of them first, and inserts all or none; it returns the row numbers it gave. A row is refused, and the table is unchanged, with an `Error::Row` that holds a `RowError`, which names the column and says what is wrong: `WrongCount` for another number of values than the table has columns, `WrongType` for a value of another type than its column, `MissingIndexed` for a `Missing` in an indexed column, and `NotANumber` for a `Float` that is "not a number"; a column that is not indexed takes `Missing`. For `insert_rows` the error is `Error::RowOfList`, which also says which row of the list it is, 1 for the first. A row goes into every projection of the table. Every projection keeps its rows in an `OpenBuckets` of the engine, of the key type of its indexed column, `i64` for `int`, `FloatKey` for `float` and `String` for `text`, chosen from the description when the table is made or opened: the key of an entry is the indexed value, its sequence number is the row number, and its value is the other columns of the row as bytes. Rows with equal indexed values are all kept. An indexed `float` of `-0.0` is kept as `0.0`; a `float` that is not indexed keeps its bits. A bucket that is full is written into the folder as one column file of the engine, named `columns-` and a number of six digits that goes up by one for every file of the table, `columns-000001` first, with the row numbers and every column of the projection; the rows of a file are in the order of their indexed value, and rows with equal values in the order of their row numbers. The lowest and the highest indexed value of the file go into the `IntervalIndex` of the projection, and the range of the open bucket is split as `OpenBuckets` does it. `Options`, with `Table::create_with` and `Table::open_with`, sets the number of rows of a bucket, `bucket_rows`, 1,000 when it is not set, and the highest number of open buckets of a projection, `max_open_buckets`, 16 when it is not set; a 0 for either is refused, with `Error::ZeroBucketRows` or `Error::ZeroMaxOpenBuckets`. `Options` also has `max_log_bytes`, the size of the log past which the table makes a save point by itself, 64 MiB when it is not set, where a 0 is refused with `Error::ZeroMaxLogBytes`, and `sync_writes`, off when it is not set, which forces the log to disk before an insert or a delete returns. `Table::rows_of` takes the name of a projection and returns every row of it as a `Row`, its row number and its values, from the column files and from the open buckets, with all columns of the projection in their order, sorted by the indexed value and then by the row number; an unknown name is `Error::UnknownProjection`. `Table::counts` returns `Counts`, with `column_files`, the number of column files of the table on disk, `files_read_by_select`, the column files `select` opened since the table was opened, `column_bytes_read_by_select`, the bytes it read from them, `rows_from_log`, the rows that `Table::open` put back from the log, and `deleted_rows`, the rows that are deleted. Every function of `Table` takes `&self`, and the state of the table is behind one lock, so a table can be shared between threads and one function runs at a time. A table has one log, the file `log` in its folder, written with the `LogWriter` of the engine with `u64` keys. An inserted row is one record of it: a put whose key is the row number, whose sequence number is not used and is 0, and whose value is the values of all columns of the row as bytes, which `columnar/src/row_bytes.rs` describes. `Table::insert` adds the record to the log before the row goes into any projection and before it returns, and `Table::insert_rows` adds the records of all its rows with one write; with `sync_writes` the log is then forced to disk, and when that fails the insert returns the error and every later insert and delete returns `Error::LogNotForced`, until the table is opened again. `Table::aggregate` takes a `Query` and a list of `Aggregate` and returns
one `Value` for each, in the order of the list, computed over the rows the
query selects: the rows of its range that pass every condition of it,
without the deleted rows. The columns the query names play no part. An
`Aggregate` is `Count`, the number of rows; `CountOf` with the name of a
column, the number of rows that have a value in it; or `Sum`, `Min`, `Max`
or `Avg` with the name of a column: the sum, the lowest, the highest and
the average of its values. A row with no value in the column is left out
of all five. `Count` and `CountOf` give an `Int`. `Sum` of an `int` column
gives an `Int`, and of a `float` column a `Float`. `Min` and `Max` give a
value of the type of the column, for all three types, with `text` compared
by its bytes; of values that compare as equal, as `-0.0` and `0.0` do, the
first in the order of the answer is given. `Avg` gives a `Float`. Over no
row, and over rows that all have no value in the column, `Count` and
`CountOf` give 0, and `Sum`, `Min`, `Max` and `Avg` give `Missing`, as in
SQL.

A `Sum` of an `int` column that does not fit an `i64` is the error
`Error::SumTooLarge`, with the message `the sum of the column "count" does
not fit a whole number of 64 bits`. The `Avg` of an `int` column is
computed from the exact sum, so it is right for the same rows. The values
of a `float` column are added in the order of the answer of `select`, by
the indexed value and then the row number, so the same table gives the
same bits on every run and every machine; a sum that is "not a number", as
that of the two infinities, is always the one `f64::NAN`.

`aggregate` reads from a column file only the indexed column, the row
numbers, the columns of the conditions and the columns the list names, each
as `select` reads it. `Count` alone reads no other column, so a count over
a range reads the indexed column and the row numbers and nothing of the
other columns. What it reads is counted in `files_read_by_select` and
`column_bytes_read_by_select`, with what `select` reads.

`aggregate` refuses a query that `select` refuses, with the same error, and
refuses its list with `Error::Aggregate` and an `AggregateError`, each case
with its own message, and no file is read: for an empty list, `what to
compute is refused: the list of what to compute is empty`; for a column
the table does not have, `it names the column "size", and the table has no
such column`; for a column of another projection than the query's, `it
names the column "price", which is in the projection "by_price", and the
query is on the projection "by_id"`; and for `Sum` or `Avg` of a `text`
column, `the column "name" is of the type text, which has no sum`.

`Table::delete_rows` takes a list of row numbers and deletes those rows, and `Table::delete` takes a `Query` and deletes every row it selects, whatever columns it names; each returns how many rows it deleted. A number that no row has, and the number of a row that is already deleted, are not counted and are no error, and a query that `select` refuses is refused with the same error and deletes nothing. A delete puts the row number onto the table's list of deleted rows, which the table keeps in memory, and changes no column file and no index entry: `select` and `rows_of` leave the rows on the list out, in every projection, whether a row is in a column file or in an open bucket. A row that is inserted after a delete gets a new row number, also when its values equal those of a deleted row, and no row number is given twice. A delete is in the log before it is confirmed: one delete record of the engine's log for each deleted row, whose key is the row number, and all records of one call in one write, forced to disk with `sync_writes`; a call that deletes nothing writes nothing. A save point writes every open bucket that holds rows as a column file, under a temporary name first as every file of a table but the log, then writes the row numbers of the deleted rows into the folder as the file `deleted-rows` (`columnar/src/deleted_rows.rs`), which has the marker `PLIDELET`, the format version 1, the number of rows, the row numbers in ascending order and a CRC-32 of every byte before it at its end, with every number little-endian, then writes the table's list into the folder as the file `table-list` and forces it to disk, and then starts the log again, empty. `Table::close` makes a save point, and an insert or a delete makes one after the write that takes the log past `max_log_bytes`. The list (`columnar/src/table_list.rs`) has the marker `PLITLIST`, the format version 1, the next row number, the number of the next column file, and for every projection, in the order of the description, its column files, each with its number and its lowest and highest indexed value, and the starts of its open buckets, as `OpenBuckets::starts` gives them, with a CRC-32 of every byte before it at its end; every number is little-endian and a key is the bytes `Key::write_to` writes. `Table::open` reads the list and has the table as it was at its last save point: every row, in every projection, with the same row number, the open buckets with the same starts, and the next row number and file number where they were; it reads no column file for that. A folder with a description and no list is an empty table. `Table::open` removes what a crash can leave behind: a file with a temporary name, and a column file that the list does not name. It reads the file `deleted-rows`, and a folder without the file has no deleted rows. Then it puts every delete of the log onto the list of deleted rows and every row of the log into every projection, with the row number of its record, and the next row number is one above the highest there is; a damaged or half-written end of the log is left out, as the log of the engine does it, and so is a record whose row the list already has. It fails, and changes nothing in the folder, on a list with a wrong marker, an unknown version, a wrong checksum or a cut end, and on a list whose content does not fit the description, such as another number of projections, a lowest value above a highest, or starts that are not in ascending order, each with its own `TableListError` inside `Error::TableList`; and on a column file that the list names and that is not in the folder, with `Error::MissingColumnFile`, which names the file; on a file `deleted-rows` with a wrong marker, an unknown version, a wrong checksum, a cut end or row numbers that are not in ascending order, each with its own `DeletedRowsError` inside `Error::DeletedRows`; on a log it cannot use, one with a wrong marker, an unknown version or another key type than `u64`, with `Error::Log`; and on a put record of the log that is not a row of the table's description, with `Error::LogRecord`, which names the row number and holds a `LogRecordError`. A table that is dropped without a close, or whose program crashed, opens with every row whose insert returned, each in every projection, and with every delete that returned: a row is one record of the log, so after a crash it is in every projection or in none. `Error` is the one error type of every function of `Table`, with a message of one line for each kind. The crate uses `pli-engine` and not `pli-local`: the two stores are built on the engine side by side. `Query::condition` takes the name of a column of the projection of the query, a `Comparison`, `Equal`, `Less`, `LessOrEqual`, `Greater` or `GreaterOrEqual`, and a `Value`, and adds a condition: a row is in the answer of `select`, and is deleted by `delete`, only when it passes every condition of the query. Two conditions may name the same column, and a condition may name the indexed column. Values are compared as the type of the column says, `int` and `float` by value, with `-0.0` equal to `0.0`, and `text` by its bytes, and a row whose value in the column is missing passes no condition. A column that only a condition names is not in the answer. No second index is used: from a column file the columns of the conditions are read after the indexed column, when the file has a row in the range, and the row numbers and the named columns only when a row passes the range and every condition. A condition on a column the table does not have, on a column of another projection, with a value of another type than the column, or with a value that is `Missing` or "not a number" is refused with a `QueryError` that names the column. The five sums and the nearest rows, as more functions on `Query`, and the text form of a description for `pli` and for SQL come with later issues of [milestone 4](docs/milestone-4.md). |
| `cli/` | Rust crate `pli-cli`, the command-line program `pli`: a library with one public function, `run`, which takes the arguments and two writers, for the standard output and the error output, runs the command and returns the exit code, and the program `pli`, whose `main` only calls it. It works on a store of any of the four key types: `--key-type` names the key type when a store is made, and every later command reads it from the store. Its command `nearest` prints the keys nearest to a key, on a store of number keys. It uses `pli-local` only and reads its arguments by hand. See [The command-line program](#the-command-line-program-cli). |
| `bench/` | Rust crate `pli-bench`, the performance program: a library with the function `run`, which runs a workload on the portable store from a `Config`, with deletes, several writer threads and reader threads beside a writer when asked for, on a store of any of the four key types, and nearest searches on a store of number keys, and returns a `Report`, and the program `pli-bench`, whose `main` only calls the library function `program`, which reads the configuration from the command line, prints the report as one table and returns the exit code. Its key generator, `keys`, is public too, so that `pli-compare` loads the same keys; it gives `u64` numbers, and `bench/src/key_type.rs` has the rule that makes a key of each key type from a number. See [The performance program](#the-performance-program-bench). |
| `compare/` | Rust crate `pli-compare`, the comparison program: a library and the program `pli-compare`, whose `main` only calls the library function `run`. It runs the same workload against several key-value stores and prints one table with a row for each. A store is used through one public trait, `KvStore`, and there are three so far: `pli`, this project's store (`PliStore`), `memory`, a plain `BTreeMap` (`MemoryStore`), and `redb`, the B-tree store redb (`RedbStore`), the first store from outside this project. A fourth, `rocksdb`, RocksDB (`RocksdbStore`), is there only when the crate is built with the Cargo feature `rocksdb`, which is off by default, because RocksDB is a large C++ program that is compiled from source; a program built without it answers the store name `rocksdb` with one line that says so and the exit code 2. One set of tests that every adapter must pass, `compare/tests/adapters.rs`, is written over the trait and run for the three, and for `rocksdb` too with the feature on. Before a store is timed it runs a check, and every answer is compared with the answer of a plain map; a store that differs is left out of the timing. One more store, `faulty` (`FaultyStore`), answers wrongly on purpose, for testing that check. By default the program starts itself again once for each store, and that process hands its result back in a plain text file, so that the bytes written and the most memory used are those of one store; a store whose process fails has a row that says so, and with `--in-process` every store runs in the one process. Every lookup and every scan of the timed run is timed on its own, and the table gives how the times are spread: the median, the time that 99 in 100 are at or below and the longest, for the lookups that found their key, for those that found nothing and for the scans of each width; `compare/src/spread.rs` has the rule for picking them. The table also has, for each store, the bytes on disk, the bytes written for each byte stored and the most memory used, the last two read from Linux and "not measured" elsewhere. It uses `pli-local` and `pli-bench`, for the store and for the keys of the load patterns, and the crate `redb`, and with the feature `rocksdb` the crate `rocksdb`, and reads its arguments by hand. It is the only crate of the workspace with a dependency from outside other than `tempfile`. See [The comparison program](#the-comparison-program-compare). |
| `e2e/` | Rust crate `pli-e2e`, the end-to-end tests. So far it holds a smoke test of the engine, a test of the bucket, with `u64` keys by hand and with text keys and floating-point keys from a fixed seed, 2000 entries each, the interval checked against the lowest and the highest key and every key looked up, a test of the bucket file, for each of the four key types: a bucket with puts and deletes from a fixed seed is written, read back and compared entry by entry, a damaged file is refused, and a file of text keys read as `u64` gives the error that names both key types, a test of the range index, with a few hundred and with 100,000 bucket ranges, and of its buckets nearest first, with 30,000 ranges each of `u64`, `i64` and `FloatKey` keys, the whole order checked against a direct computation, a put-and-get test of the portable store, a test of the store writing full buckets to disk, a test of keys that are put again, checked against a plain map, a test of scans of key ranges, each compared with the same range of a sorted map, and a test of reopening: write, close, reopen and read everything back, twice, and a damaged list is refused, with a second test that fills a store with several open buckets, closes it, reads the bytes of `store-list`, which is of version 3 and names the key type `u64`, opens the store again and finds every key, and then changes the key type to text, with the right checksum, and checks that `Store::open` fails with the error for a wrong key type and changes no file, and that `check` then reads the folder as a store of text keys and reports the bucket files and the log of `u64` keys, and a small run of the performance program for each load pattern, whose exact counts are checked against values worked out in the test, the number of bucket files with a small model of the open buckets, and a test of the several open buckets: 100,000 evenly spread random keys, where a narrow scan reads at most a quarter of the bucket files with 16 open buckets and at least nine tenths of them with one, and a test of deleted keys: a few thousand puts, deletes and puts again from a fixed seed, with every `get` and several scans compared with a plain map, also after a reopen, and a test of leftover temporary files: a store is written and closed, temporary files with damaged bytes are added to its folder, and the store opens again, removes them, changes no other file and gives every key back with `get` and `scan`. It also holds a test of the engine's log, used as a store will use it, with `u64` keys, with text keys and with floating-point keys: records are added in several writes and read back, the file is cut in the middle of the last record and read again, which gives all but the last, and more records are added and everything is read. And it holds a test of recovery: a store with a small bucket capacity and a small log limit, so that full buckets are flushed and the store makes several save points by itself, runs puts, deletes and puts again from a fixed seed, checked against a plain map; it is dropped without a close and opened again, and every `get` and several scans are compared with the map, for several rounds, one of them closed cleanly; in one round the last bytes are cut off the log before the open, and the store opens and holds everything except the last write. The whole recovery test runs under both settings of `sync_writes` and checks the count of the times the log was forced to disk in each, and the small run of the performance program is also made with `--sync-writes`, with its exact counts checked, and with `--deletes`, with four `--writers`, with four `--readers`, and once for each of the four key types in each load pattern, where every `count` row but `bytes on disk` equals the row of the run of `u64` keys, `bytes on disk` is equal for `i64` and `float` and larger for `text` by the 16 more bytes of each key, and the table has the row of the key type, and with `--nearest` and `--nearest-k`, through the function behind the command line, for each load pattern and each of the three key types that are numbers, where `nearest keys found` is the number of searches times k, `files per nearest` is the same for the three key types and below `bucket files` for the sequential pattern, and a run of text keys makes no nearest search and ends with the exit code 0, and with writers, deletes and `--sync-writes` together: the lookups found and not found, the log counts, the size of the log before the last close and the bytes on disk are checked against values worked out in the test, and with several writers the counts that depend on timing are worked out from the order the run left in its bucket files or held between their limits. And it holds a test of the lock on the store's folder: a store is opened, a second open of the same folder is refused with the error that says the store is in use, and the folder opens again when the first store is closed; then the same with a store that is dropped and not closed; then two stores on two different folders, which are both open at once. And it holds a test of the command-line program `pli`, through the library function of `pli-cli`: a whole session on a temporary folder, with puts, gets, a delete, scans, a value given and read with `--hex`, `stats`, and `check` on the sound store; then one byte of a bucket file is damaged, and `check` reports it with the exit code 1 and changes nothing; and three more sessions on stores made with `--key-type`, one of text keys, one of signed whole numbers with keys below zero and one of floating-point keys with `-inf` and `inf`, each with a `--key-type` that differs from the store's and a key that is not of the type, which end with the exit code 2 and change no file. The two sessions on number keys run `nearest`, the one of signed whole numbers for a key that is in the store, for one that is not, with two keys at the same distance, after a delete of the nearest key and with a count above the number of keys, with every line checked; the session on text keys checks that `nearest` ends with the exit code 2 and its line on the error output, and changes no file. And it holds a test with real crashes: the test program is started a second time as a child process, which writes to a store with a small bucket capacity and a small log limit and reports every write that has returned; the parent kills it with `Child::kill`, 44 times, at moments that follow from a fixed seed, early, around flushes and around save points, half of them with `sync_writes` on, and checks each time that the lock on the folder is free, that the store opens and holds exactly the reported writes, with or without the one write that was in flight, and that it still takes writes and gives everything back after a close. In every second round the store is killed a second time while it recovers, and must recover all the same. This test kills the program and not the machine, so it says nothing about a power cut. And it holds the kept stores, five small store folders under `e2e/tests/data/` that were written once and are never written again: one written by the store with today's formats, with bucket files of version 3 that name the key type `u64` and hold puts and deletes, a list of version 3, which names the key type `u64` too and holds the starts of four open buckets, and a log of version 2, which names the key type as well, with writes that are in no bucket file, as a store has after a crash, one written by the store as it was at the end of issue 111, with the same formats but a list of version 2, from before the list named its key type, one written by the store as it was at the end of issue 110, with the same bucket files and list and a log of version 1 with writes that are in no bucket file, one written by the store as it was at the end of issue 47, with bucket files of version 2 that hold puts and deletes, the list, and a log with writes that are in no bucket file, as a store has after a crash, and one in the formats of milestone 1, with bucket files of version 1 and a list of version 2 and no log. `kept_store.rs` copies each folder to a temporary folder, opens the copy and compares every key and a scan of the whole key range with the content written out in the test, so every build on Linux, macOS and Windows must read them; one more test copies the kept store with a log of version 1, opens the copy, writes to it, drops it without a close, opens it again and finds the old and the new writes, with the log still of version 1 until the close; `.gitattributes` marks the folders as binary, so git changes no byte of them. The test in `kept_store_write.rs` that wrote the folders is ignored in normal runs. `portable_bytes.rs` checks the source of `pli-engine`, `pli-local` and `pli-columnar`: no code uses the byte order of the machine (`to_ne_bytes`, `from_ne_bytes`) or writes a `usize` as it is, and every number that is read is a `u32`, a `u64` or an `i64` in little-endian byte order; a floating-point number goes through `to_bits` and `from_bits`, as a `u64`; the column and the column file of the engine and the description file of the table are among the files it checks. `column_file.rs`: the column file as a table will use it: a file of 29 columns, `int`, `float` and `text` in turn, and 4000 rows from a fixed seed, with missing values, is written; two of the columns and the row numbers are read back and every value is compared, and the bytes read are below a fifth of the length of the file; then one byte inside another column is changed, and that column is refused with a checksum error that names it while the two columns from before are still read. And it holds a test of the store shared between threads, `store_threads.rs`, with `std::thread::scope`: one thread writes a list of puts, deletes and puts again that follows from a fixed seed, to a store with a small bucket capacity and a small log limit, while four threads call `get` and `scan` in a loop; every scan result must be exactly the store after some number of the writes, and for one reader that number never goes down from one scan to the next; at the end the store is compared with a plain map, also after a close and an open. The test has a time limit, so a deadlock fails it and does not hang it. And it holds a test of several threads writing, `store_writers.rs`: eight threads write to one store with a small bucket capacity and a small log limit, each puts keys of its own and all of them put again and again to sixteen shared keys, with values that name the thread and the count; afterwards every key of every thread is there with its value and every shared key holds the last value that some thread wrote to it, and the same holds after the store is dropped without a close and opened again; the test runs with `sync_writes` off and on, checks that the log was written to and forced to disk at most once per write, and has a time limit. `compare.rs`: a small run of the comparison program for each of the three load patterns, with `--in-process`, with this project's store, the plain map and redb, and a small bucket capacity, so that bucket files are written; every store passes the check that the stores agree, the table has three rows, every exact count is equal for the three stores and equals a value worked out in the test, the bytes on disk of each store equal the sizes of the files in its folder, the bytes written and the memory say "not measured", for every store there are as many times measured as lookups and as scans, the median is not above the time that 99 in 100 are at or below and that time is not above the longest, and the store the run left holds the keys of `pli-bench`; with the feature `rocksdb` of `pli-e2e`, which turns on the one of `pli-compare`, the runs include `rocksdb`, and the table has four rows with equal exact counts. `compare_agreement.rs`: the stores must agree: a small run of the comparison program with `pli`, `memory` and `faulty`, the store that answers wrongly on purpose; `faulty` is left out, with a message that names the operation and the key, the other two are in the table with their exact counts, and the result says that one store was left out. `checksum.rs`: the checksum of the files, with a CRC-32 of the test's own, computed one bit at a time: for every bucket file and the file `store-list` of each kept store under `e2e/tests/data/`, read in place and never written, and of a store written now with a small bucket capacity, a few thousand keys and values of several lengths, the empty value among them, the last four bytes equal that CRC-32 of the bytes before them and `pli_engine::crc32` of them; then one byte in the middle of one bucket file is changed, and `check` reports a checksum that does not match for that file. `key_types.rs`: the four key types, through the public interface of `pli-engine` only: 5000 keys of each type from a fixed seed, the lowest and the highest values among them, are written one after the other into one list of bytes and read back in order, which gives the same keys; and the keys are sorted by `Ord` and the order is checked against a sort of the plain values, with `f64::total_cmp` for the floating-point numbers and the bytes for the text; and 4000 intervals of each key type are made from a fixed seed with ends among the same keys, some of one key and some with the ends the wrong way round, which `Interval::new` refuses, and `contains` and `overlaps` are checked against a direct comparison of the plain values of the ends; and each of the 5000 keys of each type is turned into text with `to_text` and read back with `from_text`, which gives the same key. `store_key_type.rs`: the portable store and a bucket file of another key type: a store is written and closed, and one of the bucket files its list names is replaced with a sound bucket file of text keys; `Store::open`, `Store::open_with` and `Store::open_existing` fail with the error that names the file and both key types, `check` reports the file with the same reason, and no file of the folder is changed. `store_key_types.rs`: the portable store with each key type that is not `u64`: a store of `String` keys, one of `FloatKey` keys and one of `i64` keys, each with a bucket capacity of 8 and four open buckets, runs 2001 puts, deletes and puts again from a fixed seed on 350 of 400 keys, the empty text, both infinities and the lowest and the highest whole number among them, and is checked against a sorted map: `get` for every key, a scan of all keys and 60 scans of ranges from the seed; it is checked again after a drop without a close and a reopen, and, after as many writes again, after a close and a reopen; then the folder is opened as a store of `u64` keys with each of the four functions that open a store, each fails with `Error::WrongKeyType`, and no file of the folder has changed. `open_buckets.rs`: the open buckets, through the public interface of `pli-engine` only: 40,000 `String` keys, and 40,000 `FloatKey` keys, from a fixed seed, puts and some deletes, go through an `OpenBuckets` with a capacity of 16 and at most 48 open buckets; the test keeps a model of its own, a sorted list of starts, and checks that every full bucket that is handed out holds only keys of the range it owned at that moment, that the number of open buckets never passes the highest number, and that every key that was sent is in exactly one bucket, handed out or still open. `check_key_types.rs`: the check of a folder for a store of text keys and one of floating-point keys, each made through `Store` with 300 keys and a bucket capacity of 16, so with several bucket files: `key_type` gives the key type of the store and `check` finds no problem; then one byte of a bucket file is changed, and `check` reports the checksum of that file; then another bucket file is replaced with one written with `pli_engine::write_bucket_file` that holds a key outside the range of the file, and `check` reports `KeyOutsideRange` with that key as text; no file of the folder is changed by either function. `store_nearest.rs`: the portable store asked for the k nearest keys, with `u64`, `i64` and `FloatKey` keys: a store with a bucket capacity of 8 and four open buckets runs 3001 puts, deletes and puts again from a fixed seed on 400 keys, and the whole answer of `nearest`, keys, values and order, is checked against a sorted map kept beside it, for 62 keys in each check, the lowest and the highest key of the type among them, each with four values of k, and some with every key of the store and more; it is checked again after a close and a reopen, after as many writes again, and after one more close and reopen. A second test puts 5,000 keys in ascending order and checks that one search for 10 keys adds fewer to `files_read_by_nearest` than a tenth of the bucket files of the store, before and after a reopen. And it holds the first test of the columnar database, `table_description.rs`: the table of six columns and three projections from "How a table works" in [`docs/milestone-4.md`](docs/milestone-4.md) is made on a folder, closed and opened, and has the same description; each broken rule of a description is refused with its message, a name of 65 characters among them, and a name of 64 is taken; a second open of the folder is refused while the table is open, after `create` and after `open`; and a table dropped without a close is opened again. And `table_insert.rs` inserts rows: a table with a projection indexed on an `int`, one on a `float` and one on a `text` column, with buckets of 64 rows and up to 8 open buckets for each projection, takes 6000 rows from a fixed seed, one at a time and in lists, many of them with equal indexed values and some with missing values; `rows_of` of every projection equals the inserted rows, sorted by indexed value and row number, the table has written column files, and each kind of refused row is refused with its message, alone and in the middle of a list, and changes nothing. And `table_query.rs` asks range queries: a table with a projection of 29 columns indexed on an `int`, one indexed on a `float` and one indexed on a `text` column, with buckets of 100 rows, takes 8000 rows from a fixed seed in ascending order of the `int`; 150 ranges from the seed on each projection, with each kind of end and with all columns or named ones, are checked against a list the test keeps: row numbers, values and order; a narrow range on the `int` projection opens fewer than a tenth of the column files of that projection, and a query for 2 of the 29 columns reads fewer than a fifth of the bytes that the same range reads for all columns. `e2e/tests/table_reopen.rs` is the test of a table closed and opened again: 1500 rows from a fixed seed, with missing values, are inserted into a table of three projections, indexed on an `int`, a `float` and a `text` column; the table is closed and opened, and every projection is checked against a list the test keeps, through `select` with and without a range; 700 rows more are inserted, the table is closed and opened again, and checked again; then, each on a copy of the folder, a list with a changed byte is refused and no file has changed, a removed column file is refused by its name, a column file and a temporary file that the list does not name are gone after an open, and rows inserted before a drop without a close are there after the next open, from the log of the table, with all rows from before the last close. `e2e/tests/table_recovery.rs` is the test of the log of a table: a table of three projections, with buckets of 32 rows, goes through five rounds; in each, rows from a fixed seed are inserted, one at a time and in lists, the table is dropped without a close and opened, and every projection is checked against a list the test keeps, through `rows_of` and through `select` with and without a range; the first round has every row in the log and column files in no list, the second comes after a clean close, so rows are in the column files of the list and in the log, the third has a small `max_log_bytes`, so the table makes save points by itself and the log stays small, in the fourth the log is cut in the middle of its last record before the open, and every row but the last is there, in every projection, and the last is in none, and the fifth runs with `sync_writes`. `table_delete.rs` is the test of deleted rows: a table of three projections, with buckets of 16 rows and a `max_log_bytes` of 4000 bytes, takes steps from a fixed seed, each an insert, a delete by row numbers, a delete by a range on one of the three indexed columns, or an insert of rows that equal deleted ones; the test keeps a list of the rows that are there, checks what every delete returns, and after every few steps checks every projection against the list, through `rows_of` and through `select` with and without a range, also after a drop without a close and an open and after a close and an open; in a round of deletes alone the bytes of every column file from before it are unchanged; rows that equal deleted ones are there under new row numbers; and a query with no range deletes every row, after which the table takes rows again. `e2e/tests/table_conditions.rs` is the test of conditions: a table of three projections, indexed on an `int`, a `float` and a `text` column, each with an `int`, a `float` and a `text` column and with missing values, takes 3000 rows from a fixed seed; 150 queries from the seed with a range and one condition, 150 with a range and two conditions and 150 with conditions and no range, on every projection and with every comparison, are checked against a list the test keeps: row numbers, values and order; a query whose condition no row passes reads fewer column bytes than the same query without the condition; and deletes with conditions delete exactly the rows the list expects, from every projection, also after a close and an open. `e2e/tests/table_aggregate.rs` is the test of the count, the sum, the lowest, the highest and the average: a table of three projections, one of 29 columns indexed on an `int`, one indexed on a `float` and one on a `text` column, with missing values, takes 4000 rows from a fixed seed, and about one in eight is deleted; for 120 ranges from the seed on every projection, each with and without a condition, all six are asked of columns of every type they take and checked against a direct computation on a list the test keeps, `float` results bit for bit; and a `Count` over a range of the projection of 29 columns reads fewer than a fifth of the column bytes that a `select` of all columns reads for the same range. |
| `cpp/` | C++ system used for the PLI+ and LDI experiments: `PLIDB` (`Put`/`Get`), the in-memory IB+-Tree, the on-disk IB-Tree, and the I/O handler (`Queries/`, `Threads/`, `Buffer/`). `tests/PLIPlus_test.cc` is the experiment driver. |
| `python/pli/` | Python 2 prototype of the same structures: `IBTree`, `IBPlusTree` (including the interval tuning in `reShape`), `PLI`, an `LSMTree` baseline and a `BloomFilter`. |
| `python/experiments/` | Evaluation and data-preparation scripts that drive `python/pli` against PostgreSQL. |
| `simulation/` | Min-Max simulation: sort, window and interval eviction policies, data-distribution generators, and NYC taxi statistics tools. |
| `data/` | Small index metadata and bucket files used by the experiments. See `data/README.md` for the datasets that are not stored here. |
| `results/` | Raw output of the IB-Tree and IB+-Tree experiments. |
| `docs/` | [`roadmap.md`](docs/roadmap.md): the plan for a key-value store and a columnar database built on this code, each in a portable and a cloud version. [`milestones.md`](docs/milestones.md): the milestones in order, with [`milestone-1.md`](docs/milestone-1.md) and [`milestone-2.md`](docs/milestone-2.md): the first two in detail, [`skills-step.md`](docs/skills-step.md): the proposed step that gives the agent skills for the routine work, and [`milestone-3.md`](docs/milestone-3.md): the plan for the first comparison with other stores, with [`comparison-1.md`](docs/comparison-1.md): the report of that comparison, the store against redb and RocksDB at 1 million and at 10 million keys. [`milestone-4.md`](docs/milestone-4.md): the plan for the portable columnar database. [`code-layout.md`](docs/code-layout.md): where the Rust source and tests go. [`file-formats.md`](docs/file-formats.md): every file of a store folder with its format version, and the rule for a change of a format. |

The folder `.claude/skills/` holds skills for the agent that works on this
repository: a page of instructions and small scripts for each routine job.
They are `run-tests`, `run-bench`, `read-ci`, `run-factory`,
`write-issues`, `sort-findings` and `report-status`. Their scripts also work by hand,
with or without a Rust toolchain on the machine:
`.claude/skills/run-tests/scripts/checks.sh` runs every check and test the
factory runs, and `.claude/skills/run-bench/scripts/bench.sh` runs the
performance program for the three load patterns.

## Rust (`engine/`, `local/`, `columnar/`, `bench/`, `cli/`, `compare/`, `e2e/`)

The repository root is a Cargo workspace with seven crates: `pli-engine` in
`engine/`, `pli-local` in `local/`, `pli-columnar` in `columnar/`, the
columnar database, `pli-bench` in `bench/`, the performance
program, `pli-cli` in `cli/`, the command-line program `pli`, `pli-compare`
in `compare/`, the comparison program, and `pli-e2e`
in `e2e/`, which holds only the end-to-end tests. It
needs a stable Rust toolchain with `rustfmt` and `clippy`
(install with [rustup](https://rustup.rs)). Run these from the repository
root:

```bash
cargo build --workspace                      # build
cargo test --workspace --exclude pli-e2e     # unit and integration tests
cargo test -p pli-e2e                        # end-to-end tests
cargo test --workspace                       # all of the tests
```

Every change must also pass the format and lint checks. CI runs them with the
unit and integration tests in the job `check`, and runs the end-to-end tests
in a job of their own, `e2e`. Both run on Linux. CI runs the lint check and
all of the tests on macOS and Windows too, in the jobs `check-macos`,
`check-windows`, `e2e-macos` and `e2e-windows`, so every pull request is
tested on the three systems:

```bash
cargo fmt --all -- --check
cargo clippy --workspace --all-targets -- -D warnings
```

[`docs/code-layout.md`](docs/code-layout.md) says where source and tests go.
[`docs/file-formats.md`](docs/file-formats.md) lists the files of a store
folder and their format versions, the column file of the engine, and the
files of a table folder, the log of a table among them.

## A table (`columnar/`)

A table is made on a folder from a description, and rows are inserted into
it. This table has two projections, one indexed on `id` and one on `price`:

```rust
use pli_columnar::{
    Aggregate, ColumnType, Comparison, Description, End, Projection, Query, Table, TableColumn,
    Value,
};

let description = Description::new(
    [
        TableColumn::new("id", ColumnType::Int),
        TableColumn::new("name", ColumnType::Text),
        TableColumn::new("price", ColumnType::Float),
    ],
    [
        Projection::new("by_id", ["id", "name"], "id"),
        Projection::new("by_price", ["price"], "price"),
    ],
)?;
let table = Table::create("my-table", description)?;

// The values of a row are in the order of the columns. A row gets a row
// number: 1 for the first row, and one more for every row after it.
let first = table.insert(&[Value::Int(7), Value::Text("pen".to_string()), Value::Float(1.5)])?;
assert_eq!(first, 1);

// A list of rows is inserted whole or not at all. A column that is not
// indexed takes a missing value.
let numbers = table.insert_rows(&[
    vec![Value::Int(3), Value::Missing, Value::Float(0.25)],
    vec![Value::Int(7), Value::Text("ink".to_string()), Value::Float(9.0)],
])?;
assert_eq!(numbers, [2, 3]);

// A projection read whole: its columns of every row, sorted by the indexed
// value and then by the row number.
for row in table.rows_of("by_id")? {
    println!("{} {:?}", row.number, row.values);
}
// 2 [Int(3), Missing]
// 1 [Int(7), Text("pen")]
// 3 [Int(7), Text("ink")]

// A range query: the rows of one projection whose indexed value is in a
// range, here the rows with an `id` above 3 and up to 7, with the columns
// that are named, in the order they are named.
let query = Query::new("id")
    .low(End::NotIncluded(Value::Int(3)))
    .high(End::Included(Value::Int(7)))
    .columns(["name", "id"]);
for row in table.select(&query)? {
    println!("{} {:?}", row.number, row.values);
}
// 1 [Text("pen"), Int(7)]
// 3 [Text("ink"), Int(7)]

// A condition on another column of the same projection: of the rows with
// an `id` from 3 to 7, those whose `name` is "ink". Row 2 has no `name`
// and passes no condition on it.
let query = Query::new("id")
    .low(End::Included(Value::Int(3)))
    .high(End::Included(Value::Int(7)))
    .condition("name", Comparison::Equal, Value::Text("ink".to_string()));
for row in table.select(&query)? {
    println!("{} {:?}", row.number, row.values);
}
// 3 [Int(7), Text("ink")]

// A count and an average over the rows a query selects: here how many
// rows have a `price` of 1 or more, and the average of their prices,
// 1.5 and 9.0. One value comes back for each, in the order of the list.
let query = Query::new("price").low(End::Included(Value::Float(1.0)));
let list = [Aggregate::Count, Aggregate::Avg("price".to_string())];
assert_eq!(table.aggregate(&query, &list)?, [Value::Int(2), Value::Float(5.25)]);

// A delete, by row numbers or by a query: here row 2, and then the rows
// with a `price` of 5 or more, which is row 3. Each returns how many rows
// it deleted, and every query leaves those rows out, in every projection.
assert_eq!(table.delete_rows(&[2])?, 1);
let expensive = Query::new("price").low(End::Included(Value::Float(5.0)));
assert_eq!(table.delete(&expensive)?, 1);
assert_eq!(table.rows_of("by_id")?.len(), 1);
table.close()?;
```

A `Query` is made with the name of the indexed column of a projection, and
then asks for every row of that projection, with all its columns in their
order: `rows_of` gives the same rows. `low` and `high` narrow it to a range
of the indexed value. Each end is an `End`: `Open`, `Included` with a value
that is in the range, or `NotIncluded` with a value that is not. `columns`
names the columns of the answer; the indexed column is in the answer only
when it is named. `Table::select` returns the rows in the order of the
indexed value, lowest first, and rows with equal values in the order of
their row numbers, from the column files and from the open buckets alike. A
range whose low end is above its high end gives an empty answer.

`condition` adds a condition on a column of the same projection: the name
of the column, a `Comparison`, which is `Equal`, `Less`, `LessOrEqual`,
`Greater` or `GreaterOrEqual`, and a `Value`. A query may have any number
of conditions, and a row is in the answer only when it passes all of them.
Two conditions may name the same column, so "a `price` between 2 and 5" is
two conditions, and a condition may name the indexed column. The value of
a row is compared with the value of the condition as the type of the
column says: `int` and `float` by value, with `-0.0` equal to `0.0`, and
`text` by its bytes. A row whose value in the column is missing does not
pass the condition, whatever the comparison is. A column that only a
condition names is not in the answer. A condition is checked row by row on
what the index returned: no second index is used.

A query works on one projection. The index of the projection gives the
column files whose range of indexed values overlaps the range, and no other
file is opened. From a file the indexed column is read first; the columns
of the conditions are read only when the file has a row in the range; the
row numbers and the named columns are read only when a row of the file
passes the range and every condition; and a column that neither a
condition nor the answer names is not read. `Table::counts` shows it:
`files_read_by_select` is the number of column files `select` and
`aggregate` opened since the table was opened, and
`column_bytes_read_by_select` the bytes they read from them, next to
`column_files`, the column files on disk.

A query is refused, and no file is read, for a column the table does not
have; for a first column that is not the indexed column of a projection,
for example `the query is refused: the column "name" is not the indexed
column of a projection: it is in the projection "by_id", whose indexed
column is "id"`; for a named column that is in another projection, where
the message names both projections; and for an end of the range whose value
has another type than the indexed column, or is `Missing` or "not a
number". A condition is refused in the same way, each case with its own
message that names the column: on a column the table does not have, `a
condition names the column "size", and the table has no such column`; on a
column of another projection, `a condition names the column "price", which
is in the projection "by_price", and the query is on the projection
"by_id"`; with a value of another type than the column, `the column "name"
is of the type text, and the value of its condition is of the type int`;
and with a value that is `Missing` or "not a number", `the value of the
condition on the column "name" is a missing value` and `the value of the
condition on the column "price" is "not a number"`.

A row is refused, and the table is unchanged, when it has another number of
values than the table has columns, when a value has another type than its
column, when the value of an indexed column is missing, and when a `Float`
is "not a number". The error names the column and says what is wrong, for
example `the row is refused: the column "id" is indexed, and its value is
missing`. `Table::insert_rows` inserts all rows of its list or none: also
when a column file cannot be written, a full disk for example, none of the
list is in the table.

`Table::delete_rows` takes a list of row numbers and deletes those rows,
and `Table::delete` takes a `Query` and deletes every row it selects, the
rows of its range that pass every condition of it; the columns the query
names play no part. Each returns how many rows it
deleted. A number that no row has, and the number of a row that is already
deleted, are not counted and are no error. A query that `select` refuses is
refused by `delete` with the same error, and nothing is deleted. A delete
puts the row number of the row onto the table's list of deleted rows, which
the table keeps in memory and every query skips: `select` and `rows_of`
leave those rows out, in every projection. No column file and no index
entry is changed; the space comes back when buckets are merged, in a later
milestone. A row that is inserted after a delete gets a new row number,
also when its values equal those of a deleted row: no row number is given
twice. `Table::counts().deleted_rows` is the number of deleted rows.

`Table::create_with` and `Table::open_with` take `Options`: `bucket_rows`,
the number of rows of a bucket, 1,000 by default, and `max_open_buckets`,
the highest number of open buckets of a projection, 16 by default. A bucket
that is full is written into the folder as one column file, `columns-000001`
and so on. The two settings of the log, `max_log_bytes` and `sync_writes`,
are below.

`Table::close` makes a save point of the table. A save point writes the
rows that wait in memory, every open bucket that holds rows as one column
file, then the row numbers of the deleted rows, the file `deleted-rows`,
and then the table's list, the file `table-list`: the next row
number, the number of the next column file, and for every projection its
column files with their lowest and highest indexed values and the starts of
its open buckets. The list is forced to disk, and then the log of the table
is started again, empty. `Table::open` reads the list and has the table as
it was closed, with every row in every projection, the same row numbers,
the same deleted rows, and the next row number where it was:

```rust
let table = Table::open("my-table")?;
// Three rows were inserted and two of them deleted. The numbers of the
// deleted rows are not given again.
assert_eq!(table.rows_of("by_id")?.len(), 1);
let fourth = table.insert(&[Value::Int(2), Value::Missing, Value::Float(3.0)])?;
assert_eq!(fourth, 4);
table.close()?;
```

### What a table promises after a crash

A table has a log, the file `log` in its folder: the log of the engine,
which the key-value store uses too. Every row is written to it whole, as
one record with its row number and the values of all its columns, before
`Table::insert` returns, and before the row goes into any projection.
`Table::insert_rows` writes the records of all its rows with one write.
A delete is in the log before it is confirmed too: `Table::delete_rows` and
`Table::delete` write one delete record for each deleted row, whose key is
the row number, all records of one call with one write. A call that deletes
nothing writes nothing.

So this is the promise: **a row whose insert returned without an error is
in the table when it is opened again**, in every projection, with its row
number, whether the table was closed, dropped without a close, or its
program crashed. A row is one record, and a record that a crash cut short
is left out whole, so after a crash a row is in every projection or in
none, never in some. A row whose insert had not returned when the program
crashed is there or not there, whole. The same holds for a delete: **a
delete that returned without an error is there when the table is opened
again**, and the table below reads for a deleted row as for an inserted
one.

`Table::open` first has the table as it was at its last save point, from
the table's list, and removes what a crash can leave behind: a file with a
temporary name, and a column file that the list does not name, which was
written after that save point. It reads the file `deleted-rows`, which that
save point wrote; a folder without the file has no deleted rows. Then it
puts every delete of the log onto the list of deleted rows and every row of
the log back into
every projection, and the next row gets a number one above the highest
there is. `Table::counts().rows_from_log` says how many rows that was. A
damaged or half-written end of the log is left out and cut off.

The log does not grow without end. `Table::close` makes a save point, and
the table makes one by itself: an insert or a delete whose write takes the log past
`Options::max_log_bytes`, 64 MiB when it is not set, makes a save point
before it returns. A 0 is refused.

What the promise covers depends on `Options::sync_writes`, as for the
key-value store:

| `sync_writes` | a crash of the program | a power cut |
|---|---|---|
| `false` (the default) | every confirmed row survives | the rows up to the last save point survive; the rows after it can be lost |
| `true` | every confirmed row survives | every confirmed row survives |

With `sync_writes` an insert or a delete forces the log to disk before it
returns, which is slower, often by far. When a forcing fails, the insert or
the delete returns the error, and the table takes no more rows and no more
deletes: every later one returns `an earlier insert or delete could not
force the log to disk: open the table again before the next insert or
delete`, until the table is opened again.

For that promise the table does two more things, as the key-value store
does. `Table::create` forces the folder of the table to disk, and the
folder above every folder it made, so that a power cut does not take the
new table. And a `Table::open` with `sync_writes` on a log that holds
records makes a save point after it put the rows back and before the table
takes a row: the records of the table before may never have reached the
disk, for example after a forcing that failed, and a new record behind them
would be lost with them. A folder cannot be forced to disk on Windows, and
that part is left out there.

The end-to-end test `e2e/tests/table_recovery.rs` drops a table without a
close in several rounds and checks every projection after each open. It
does not kill a program: a test that does that comes with a later issue.
`e2e/tests/table_delete.rs` runs inserts and deletes from a fixed seed,
checks every projection against a list of its own, also after a drop
without a close and after a close, and checks that no column file from
before a round of deletes has changed.

`Table::open` fails, and changes nothing in the folder, on a list it cannot
use: one with a wrong marker, an unknown version, a wrong checksum or a cut
end, and one whose content does not fit the description, for example `the
table's list: the list has 2 projections, and the description of the table
has 3`. It fails too when the list names a column file that is not in the
folder, and the error names the file: `the table's list names the column
file columns-000003, which is not in the folder`. It fails on a file
`deleted-rows` it cannot use, one with a wrong marker, an unknown version,
a wrong checksum, a cut end or row numbers that are not in ascending order,
for example `the file of the deleted rows: the end of the file is cut off`.
It fails on a log it
cannot use, one with a wrong marker, an unknown version or another key type
than `u64`, for example `the log of the table: the log file holds keys of
the type text, and keys of the type u64 were expected`, and on a put record
of the log that is not a row of the table's description, with an error that
names the row number: `the log of the table: the record of row 12 is not a
row of the table: there are bytes after the value of the last column`.

`e2e/tests/table_conditions.rs` asks queries with a range and one or two
conditions, and with conditions and no range, on every projection of a
table and with every comparison, and checks every answer against a list of
its own.

`e2e/tests/table_aggregate.rs` fills a table of three projections from a
fixed seed, with missing values and some deleted rows, asks for all six
over many ranges, with and without a condition, and checks each value
against its own computation on a list it keeps, a `float` bit for bit.

The nearest rows come with the next issues of
[milestone 4](docs/milestone-4.md).

## How safe a confirmed write is (`sync_writes`)

A `put` or a `delete` of the portable store that returned without an error
is confirmed. `Options::sync_writes` chooses what that means:

| `sync_writes` | A write is confirmed when | A crash of the program | A power cut |
| --- | --- | --- | --- |
| `false` (the default) | its log record has been handed to the operating system | every confirmed write survives | the writes up to the last save point survive; the writes after it can be lost |
| `true` | the log has been forced to disk with the record in it | every confirmed write survives | every confirmed write survives |

A crash of the operating system counts as a power cut. A save point is a
`close`, or the one the store makes by itself when the log has grown past
`max_log_bytes`.

The safer setting is slower, often by far. Without it a write ends when the
operating system has the record in its memory, and the system writes it to
the disk later, many records at once. With it every `put` and every `delete`
waits until the disk itself says that the record is stored, and a disk takes
far longer for that than memory takes for a copy.

`Counts::log_forced_to_disk` is the number of times the log was forced to
disk for a write since the store was opened: 0 with the option off. With it
on and one thread writing it is the number of writes. When several threads
write at once, the writes that wait together are added to the log with one
write to the file and share one forcing, so it is then at most the number of
writes, and equal to `Counts::log_written_to`, the number of times the log
was written to. The forcing of a save point is not counted.
When the forcing fails, the `put` or the `delete` returns the error and is
not confirmed, but its record is in the log and its entry is in the store.
The log on disk may then have a hole where that record is, and a record
behind a hole is lost with it. So every later `put` and `delete` returns
`Error::LogNotForced` and changes nothing, until the store is closed, which
is a save point, or opened again.

With the option on, `open` does two more things, and neither is counted.
It forces the folder of the store to disk, which makes the name of the log
file last, and the folder above it when it created the store's folder; on
Windows a folder cannot be forced to disk, and this is left out there. And
when the log holds records, it makes a save point after it applied them and
before it takes a write: the records of the store before may never have
reached the disk, and a new record behind them would be lost with them.

What the tests show: no test cuts the power. The tests show that the forcing
happens, by its count, and that the store holds the same data under both
settings. They do not show that the disk kept the data.

## The command-line program (`cli/`)

`pli` uses the portable store from a terminal. Every command opens the store
in a folder, does its work and closes it. A store has keys of one of four key
types, named once, with `--key-type`, when the store is made. Build it and run it from the
repository root:

```bash
cargo build --release -p pli-cli             # the program is target/release/pli
./target/release/pli --help
cargo run -q -p pli-cli -- --help            # or build and run in one step
```

| Command | What it does |
| --- | --- |
| `pli put <folder> <key> <value>` | Stores the value under the key. |
| `pli get <folder> <key>` | Prints the value and a line end. For a key that is not there it prints nothing, and the exit code is 1. |
| `pli delete <folder> <key>` | Deletes the key. A key that is not there is not an error. |
| `pli scan <folder> <low> <high>` | Prints one line for each key from `<low>` to `<high>`, both included, ascending in the order of the key type: the key, a tab, the value. |
| `pli nearest <folder> <key> <count>` | Prints one line for each of the `<count>` keys of the store nearest to `<key>`, as `scan` prints a line: the key, a tab, the value. The lines are in the order `Store::nearest` gives: nearest first, and of two keys at the same distance the lower one first. `<count>` is a whole number from 0 up; a store with fewer keys prints all of them, and a count of 0 prints nothing. Only for stores of the key types `u64`, `i64` and `float`: on a store of text keys it is an error, since two texts have no distance. |
| `pli stats <folder>` | Prints seven lines, each a name and what it stands for: the key type of the store, and six numbers, the bucket files, the bytes on disk, the open buckets, the entries waiting in memory, the size of the log in bytes, and the next sequence number. |
| `pli check <folder>` | Reads every bucket file, the list and the log, and prints every problem it finds, one per line, each starting with the name of the file: a checksum that does not match, a file that is cut short, a file the list names that is missing, a bucket file with a key outside the range the list gives for it, a bucket file or a log with another key type than the list of the store names, which the store cannot use. It checks a store of any key type, and prints a key as `Key::to_text` gives it. The last line says whether the store is sound. The exit code is 0 for a sound store and 1 for a damaged one. It changes nothing in the folder. |
| `pli --help`, `pli --version` | Print the usage text, and the version. |

The key type of a store is one of four. `--key-type <type>` names it when
`put` or `delete` makes the store, and a store made without the option has
`u64` keys. A key on the command line, the key of `put`, `get`, `delete` and
`nearest` and the two ends of `scan`, is read as a key of the key type of the
store, as `Key::from_text` reads it:

| Key type | How a key is written |
| --- | --- |
| `u64` | A whole number from 0 to 18446744073709551615, such as `42`. |
| `i64` | A whole number from -9223372036854775808 to 9223372036854775807, such as `-5`. |
| `float` | A floating-point number, such as `1.5`, `-2`, `1e10`, `inf` or `-inf`. "Not a number" is no key, and `-0` is the key `0`. |
| `text` | Any text, such as `alice`. Text keys are ordered by their bytes in UTF-8. |

On a folder that holds a store, every command finds the key type with
`pli_local::key_type`, so the option is not needed. When it is given and
names another key type than the store has, the command fails with a line
that names both key types, and changes nothing in the folder. `--key-type`
without a name, or with a name that is none of the four, is an error whose
line lists the four names. Text that is not a key of the key type of the
store is an error whose line names the text and the key type.

`scan` and `nearest` print each key as `Key::to_text` gives it: a number in the shortest
form that reads back as the same key, and a text key as it is. In a text key,
a tab is printed as `\t`, a line feed as `\n`, a carriage return as `\r` and
a backslash as `\\`, so that a line of the output is always one key, a tab
and the value. A key on the command line is taken as it is typed: these
forms are not read back there.

A value is text. With
`--hex`, `put` takes the value as hexadecimal digits, two for a byte, and
`get`, `scan` and `nearest` print values that way. Without `--hex`, they
refuse a value that is not valid UTF-8 text, with a message that names
`--hex`; a `scan` or a `nearest` that meets such a value prints no line at
all. An argument
that starts with `--` is an option wherever it stands; after an argument that
is only `--`, nothing is an option, so a value or a key can start with `--`.
An argument that starts with one `-` is no option, so a negative number, such
as `-5`, is a key.

`put` and `delete` make a new store in an empty or missing folder. `get`,
`scan`, `nearest`, `stats` and `check` never make one: on a folder with no store they
fail, with `--key-type` as without it. Closing the store is a save point, so
every `put` and every `delete` leaves one small bucket file; they are merged
in a later milestone.

Exit codes: 0, the command did its work. 1, `get` found no value for the key,
or `check` found the store damaged. 2, an error, with one line on the error
output that starts with `pli: `: a wrong command, a missing or extra
argument, a key that is not of the key type of the store, a count of
`nearest` that is not a whole number from 0 up, `nearest` on a store of text
keys, a `--key-type`
that names no key type or another one than the store has, an argument that
is not valid UTF-8 text, a store that is in use by another program, a store
that cannot be opened.

An example session, with `pli` for `./target/release/pli`. The lines that
start with `$` are typed, and the others are printed:

```text
$ pli put my-store 10 ten
$ pli put my-store 20 twenty
$ pli get my-store 10
ten
$ pli get my-store 11
$ echo $?
1
$ pli scan my-store 0 100
10	ten
20	twenty
$ pli put --hex my-store 30 00ff
$ pli get --hex my-store 30
00ff
$ pli get my-store 30
pli: the value of the key 30 is not valid UTF-8 text: print it with --hex
$ pli delete my-store 20
$ pli stats my-store
key type: u64
bucket files: 4
bytes on disk: 361
open buckets: 1
entries in memory: 0
log bytes: 13
next sequence number: 5
$ pli check my-store
the store is sound: no problem found
```

A store of text keys is made with `--key-type text` on its first `put`.
After that the option is not needed:

```text
$ pli put --key-type text names alice "a first value"
$ pli put names bob "a second value"
$ pli put names carol "a third value"
$ pli get names bob
a second value
$ pli scan names a bz
alice	a first value
bob	a second value
$ pli delete names alice
$ pli put --key-type u64 names 1 one
pli: names: the store has keys of the type text, not of the type u64 that --key-type names
$ echo $?
2
$ pli stats names
key type: text
bucket files: 4
bytes on disk: 396
open buckets: 1
entries in memory: 0
log bytes: 13
next sequence number: 5
$ pli check names
the store is sound: no problem found
```

A store of signed whole numbers takes keys below zero, and a store of
floating-point keys takes `-inf` and `inf` as its lowest and highest key:

```text
$ pli put --key-type i64 numbers -5 "minus five"
$ pli scan numbers -10 10
-5	minus five
$ pli put --key-type float levels 1.5 "one and a half"
$ pli scan levels -inf inf
1.5	one and a half
$ pli get levels one
pli: the key "one" is not a key of the type float, which is a number such as 1.5, -2, 1e10, inf or -inf
```

`nearest` prints the keys of a store of number keys nearest to a key, the
nearest first. On a store of text keys it is refused, and nothing in the
folder is changed:

```text
$ pli put numbers 3 three
$ pli put numbers 11 eleven
$ pli nearest numbers 0 2
3	three
-5	minus five
$ pli nearest numbers 7 5
3	three
11	eleven
-5	minus five
$ pli nearest names bob 2
pli: names: the nearest search needs a store of number keys, of the type u64, i64 or float: the store has keys of the type text
$ echo $?
2
```

With one byte of the value in `bucket-000001` changed by hand, `check` finds
it, and the exit code is 1:

```text
$ pli check my-store
bucket-000001: the checksum does not match: the file is damaged
the store is damaged: 1 problem found
```

## The performance program (`bench/`)

`pli-bench` uses the portable store the way a user would and reports how it
did. One run: open a store on a folder, put the keys, delete some of them,
close, reopen, run the point lookups, run the scans, run the nearest
searches, close. The store has the
default number of open buckets, 16. With `--sync-writes` it forces every put
and every delete to disk. With `--deletes` it deletes keys, with `--writers`
several threads put the keys, and with `--readers` several threads run the
lookups while one more thread puts keys. With none of these options nothing
is deleted and one thread does everything, one step after the other. With
`--key-type` the store has keys of another key type than `u64`, under the
same load. The nearest searches run after the scans, in one thread whatever
`--writers` and `--readers` are: `--nearest` says how many, and
`--nearest-k` how many keys each asks for. They need number keys, so a run
with `--key-type text` makes none. Run it in a release build, from the repository root:

```bash
cargo run --release -p pli-bench -- --pattern drifting --keys 20000 --lookups 200
cargo run --release -p pli-bench -- --pattern drifting --keys 20000 --lookups 200 --key-type text
cargo run --release -p pli-bench -- --pattern random --deletes 20000 --writers 4 --readers 4 --sync-writes
cargo run --release -p pli-bench -- --pattern random --nearest 1000 --nearest-k 5 --key-type float
cargo run --release -p pli-bench -- --help
```

| Option | Default | Meaning |
| --- | --- | --- |
| `--keys` | 100000 | the number of keys to put; no key is put twice |
| `--pattern` | `sequential` | the load pattern, see below |
| `--seed` | 1 | the seed of the random numbers; the same seed gives the same keys, lookups, scans and nearest searches |
| `--bucket-capacity` | 1000 | the number of entries a bucket of the store holds |
| `--lookups` | 1000 | the number of point lookups; each looks for a key that was put, chosen at random |
| `--scans` | 100 | the number of scans |
| `--scan-width` | 100 | the width of a scan in keys: a scan goes from a key that was put, chosen at random, up to the key this many places above it in key order, so it returns this many entries (all entries when the store has fewer) |
| `--sync-writes` | off | takes no value; the store forces every put to disk before it confirms it (`Options::sync_writes`), which is safe from a power cut and slower. Without the option the run is as before |
| `--deletes` | 0 | the number of keys to delete after the puts, each one once, chosen at random from the seed; at most `--keys`. A lookup of a deleted key finds nothing, and the scans cover the keys that are left |
| `--writers` | 1 | the number of threads that put the keys, 1 to 256. Every key is still put once: with N threads, each puts every Nth key of the pattern. The deletes come from one thread, after the puts |
| `--readers` | 0 | the number of threads that run the lookups, 0 to 256, while one more thread puts as many keys again: the keys of the pattern, each moved up by one more than the highest of them, so they are new keys above every key from before. The lookups are of the keys from before, so what they find does not depend on timing. With 0 the lookups run one after the other and nothing is put beside them |
| `--key-type` | `u64` | the key type of the store: `u64`, `i64`, `float` or `text`, see [the key types](#the-key-types-of-a-run) below. A missing or unknown name is refused with a line that lists the four names |
| `--nearest` | 100 | the number of nearest searches. They run after the scans, on the loaded store, one after the other in one thread, whatever `--writers` and `--readers` are. Each searches for the keys nearest to a key of its own: a number chosen at random from the seed, from the lowest key that was put up to the highest, which need not be a key of the store. So the same options make the same searches. A nearest search needs number keys: with `--key-type text` no search runs when the option is not given, and a number above 0 is refused with a line that says so |
| `--nearest-k` | 10 | the number of keys each nearest search asks for, at least 1; 0 is refused |
| `--folder` | a temporary folder | a missing or empty folder for the store; it is kept after the run. Without the option the store is in a temporary folder that is removed after the run |

The three load patterns:

- `sequential`: keys in ascending order, each one above the key before it.
  The seed chooses the first key, below 2^32.
- `random`: keys spread evenly over a fixed key range, the numbers below
  2^40, in random order.
- `drifting`: keys that move upward over time with a random spread around
  the current position, like timestamps that arrive a little out of order.
  The position moves up by 100 with every key, and a key is at its position
  or less than 1600 above it.

The random numbers come from a small generator in the crate (SplitMix64), so
the same seed gives the same keys on every machine. The value of a key is
the number of the key, as 8 bytes.

### The key types of a run

A pattern makes its keys as `u64` numbers, whatever the key type. With
`--key-type`, each number is turned into a key of the named type by a rule
that keeps the order: of two numbers, the lower one gives the lower key.

| `--key-type` | The key for a number | Why the order is kept |
| --- | --- | --- |
| `u64` | the number itself | nothing changes |
| `i64` | the number with its highest bit turned over, read as an `i64` | this takes 2^63 off every number, so 0 becomes the lowest `i64` and the highest number the highest |
| `float` | the number as an `f64` | every whole number below 2^53 is exact as an `f64` |
| `text` | the number in 20 decimal digits, with zeros in front | texts of one length are ordered as their digits are, from the highest place down |

The rules are in `bench/src/key_type.rs`, and nowhere else. Because the
order is kept, a store of any key type sees the same load: every key goes to
the same open bucket, and every lookup, scan and nearest search reads the
same files. So with
the same other options every `count` row but `bytes on disk` and `log bytes
at close` is the same for all four key types, in a run whose log stays below
the limit of the store, and the difference in the timings is what the key
type costs. The two rows of the nearest searches, `nearest keys found` and
`files per nearest`, are the same for `u64`, `i64` and `float`; a store of
`text` keys has no nearest search, so a run of `text` keys makes none, and
both rows are then 0, as they are for the other key types with
`--nearest 0`. The key is made from its number at each call of the store,
inside the time that is measured.

The two rows that count bytes, `bytes on disk` and `log bytes at close`, are
the same for `u64`, `i64` and `float`, whose keys are 8 bytes each, and
larger for `text`, whose keys are 24 bytes each: 4 for the length and 20
digits. `log bytes at close` holds keys only with `--readers`; without them
it is the 13 bytes of the header for every key type.

The program opens the store with the same settings for every key type. The
store makes a save point by itself when its log has grown past a limit in
bytes, `Options::max_log_bytes`, which is 64 MiB, and a save point writes
the open buckets as they are, full or not. A log record of a put is 33 bytes
with a key of 8 bytes and 49 bytes with a `text` key, and that of a delete
25 and 41. So in a run large enough for the log to pass its limit, from
about 1.37 million keys on, a store of `text` keys makes its save points at
other moments than a store of the other key types, and its other counts,
such as `bucket files`, `files per lookup` and `files per scan`, can differ
from those of the `u64` run.

`--key-type float` is refused with a configuration that can make a key of
2^53, 9007199254740992, or more, since such numbers are not all exact as an
`f64` and two keys could become one. The message says so. The highest key a
configuration can make is 2^32 - 2 + `keys` for `sequential`, 2^40 - 1 for
`random` and 100 × `keys` + 1499 for `drifting`, and with `--readers` twice
that and one more, so only a run of many million million keys is refused.

The program prints one table. This is the first command above:

```text
kind        measure                        value
----------  --------------------  --------------
setting     pattern                     drifting
setting     keys                           20000
setting     seed                               1
setting     bucket capacity                 1000
setting     lookups                          200
setting     scans                            100
setting     scan width (keys)                100
setting     sync writes                      off
setting     deletes                            0
setting     writer threads                     1
setting     reader threads                     0
setting     key type                         u64
setting     nearest searches                 100
setting     nearest k                         10
count       keys put                       20000
count       keys deleted                       0
count       lookups found                    200
count       lookups not found                  0
count       scan entries                   10000
count       bucket files                      20
count       bytes on disk                 661162
count       files per lookup               1.015
count       files per scan                 1.100
count       log written to                 20000
count       log forced to disk                 0
count       log bytes at close                13
count       entries recovered                  0
count       nearest keys found              1000
count       files per nearest              1.020
timing      puts per second               663336
timing      deletes per second                 0
timing      lookups per second             17308
timing      average scan (us)               73.3
timing      average nearest (us)           209.0
```

How to read it:

- The `setting` rows repeat the configuration of the run. `deletes`,
  `writer threads`, `reader threads`, `key type`, `nearest searches` and
  `nearest k` are the options `--deletes`, `--writers`, `--readers`,
  `--key-type`, `--nearest` and `--nearest-k`. `nearest searches` is 0 in a
  run of `text` keys without `--nearest`.
- The `count` rows are exact. They are the same on every machine and in
  every run of the same configuration and seed, and the end-to-end test
  `e2e/tests/bench_small.rs` checks them at a small size.
- A `by timing` row is a count that is not exact in this run. There are such
  rows only with more than one writer thread: the threads put their keys at
  the same time, so the order the keys reach the store in changes from run
  to run. The two counts of the log depend on it, `log written to` and
  `log forced to disk`. So do the five counts that follow from the content
  of the bucket files: `bucket files`, `bytes on disk`, `files per lookup`,
  `files per scan` and `files per nearest`, because which keys fill a bucket together, and where
  its range is split, follows from the order. Every other count stays exact
  with any number of writers, and every count is exact with any number of
  readers.
- The counts, one by one:
  - `keys put`: the number of keys that were put: `keys`, and with reader
    threads twice that, because the thread beside the lookups puts as many
    again.
  - `keys deleted`: the keys that were deleted after the puts: `deletes`.
  - `lookups found`: the lookups that found their key with its value. Every
    lookup looks for one of the first `keys` keys, so without deletes this
    equals `lookups`.
  - `lookups not found`: the lookups that found nothing, because their key
    was deleted. `lookups found` and `lookups not found` add up to
    `lookups`. With a quarter of the keys deleted, about a quarter of the
    lookups find nothing; the exact number follows from the seed.
  - `scan entries`: the entries returned by all scans together: `scans`
    times `scan width`. A scan covers `scan width` of the keys the store
    holds when the scans run: not the deleted ones, and with reader threads
    also the keys that were put beside the lookups.
  - `bucket files`: the bucket files in the folder after the run. A full
    bucket is one file, and a close writes every open bucket that holds
    entries, so without the new options there are at least `keys` divided by
    `bucket capacity`, rounded up, and at most 16 more than `keys` divided
    by `bucket capacity`, one for each open bucket. Keys in ascending order
    fill one bucket after the other and give the lowest number. A delete is
    an entry too, and fills buckets like a put. With reader threads the
    store is closed twice with entries in its open buckets, so there can be
    16 more files.
  - `bytes on disk`: the bytes of all files in the folder after the run:
    the bucket files, the store list, the log, which is empty after the
    close and has the 13 bytes of its header, and the lock file, which has
    no bytes. A deleted key takes more room, not less: its put stays in its
    bucket file, and the delete is 17 more bytes with a key of 8 bytes and
    33 with a `text` key. The room comes back when
    buckets are merged, which the store does not do yet.
  - `files per lookup`: the bucket files one lookup read, on average: the
    files all lookups read, as the store counts them, divided by `lookups`.
    This is the measure the papers use. The lowest it can be is 1, the
    file that holds the key. A lookup of a deleted key reads files too. The
    keys that are put beside the lookups with `--readers` are above every
    key from before, and so are their files, so a lookup never reads one of
    them and this number is the one of the run without readers.
  - `files per scan`: the bucket files one scan read, on average: the files
    all scans read, divided by `scans`.
  - `log written to`: the times the store wrote to its log for a put or a
    delete, as the store counts them, before and after the reopen together.
    With one writer thread every put and every delete is one write: `keys
    put` plus `keys deleted`. With more writer threads, puts that wait at
    the same moment go into the log as one write, so the number is lower,
    and how much lower depends on timing. The lower it is, the more the
    writers shared.
  - `log forced to disk`: the times the store forced its log to disk for a
    put or a delete: 0 without `--sync-writes`, and `log written to` with
    it, because each write to the log is forced once. With one writer thread
    that is once for every put and every delete. With more, the puts that
    share a write share its forcing, which is what keeps `--sync-writes`
    usable with several writers: compare `puts per second` of
    `--sync-writes` with `--writers 1` and with `--writers 8`.
  - `log bytes at close`: the size of the log file just before the last
    close. Without reader threads nothing is written after the reopen and
    it is the 13 bytes of the header. With them it also holds one record of
    33 bytes, or of 49 bytes with `text` keys, for each key that was put
    beside the lookups, unless the log
    grew past 64 MiB and the store started it again at a save point. The
    close then empties it.
  - `entries recovered`: the puts and deletes the reopen put back from the
    log. A run closes its store before it opens it again, and a close
    leaves nothing in the log, so this is 0. Another number would mean that
    the close did not do its work.
  - `nearest keys found`: the keys all nearest searches returned together.
    A search returns the keys it asked for, so this is `nearest searches`
    times `nearest k`, unless the store holds fewer keys than `nearest k`:
    then a search returns all of them. A deleted key is never returned. It
    is 0 when no search ran: with `--nearest 0`, with `text` keys and when
    no key was put.
  - `files per nearest`: the bucket files one nearest search read, on
    average: the files all nearest searches read, as the store counts them,
    divided by the searches. A search reads the files whose key range is
    nearest to its key first and stops when no file it has not read can
    hold a nearer key, so for a small `nearest k` on keys that arrive in
    order this stays near 1, far below `bucket files`. With `--readers`
    the keys that were put beside the lookups are searched too, and those
    of them that are still in the open buckets are read from memory, not
    from a file.
- The `timing` rows depend on the machine and change from run to run. They
  are reported and never fail a test.
  - `puts per second`: `keys`, divided by the time of the puts before the
    reopen, from all writer threads together, and of the close after them,
    which writes the last buckets. Every put adds its record to the log
    first, and with `--sync-writes` it waits until the log is forced to
    disk, so this number is then far lower. The deletes and the puts beside
    the lookups are not in it.
  - `deletes per second`: `deletes`, divided by the time they took. 0 when
    nothing is deleted. A delete costs what a put costs: a record in the
    log, forced to disk with `--sync-writes`, and an entry in a bucket.
  - `lookups per second`: the lookups, divided by the time from the first
    to the last of them, with all reader threads together. With `--readers`
    a thread puts keys during that time; it can be done before the readers
    or after them, so this shows lookups beside a writer best when there
    are many keys and many lookups.
  - `average scan (us)`: the average time of one scan, in microseconds.
  - `average nearest (us)`: the average time of one nearest search, in
    microseconds. 0 when no search ran.

CI runs the program on every pull request and on every push to `main`, in
the job `perf` of `.github/workflows/ci.yml`: once for each load pattern,
always with 100,000 keys, seed 1 and the other defaults above, so without
deletes, with one thread and with 100 nearest searches for 10 keys each. To find the
tables of a run, open the run on the Actions page of the repository, or
follow the `perf` check of a pull request to it. The run's summary page shows
the three tables, and under Artifacts the same tables can be downloaded as
`perf-table`, which holds the file `perf-table.txt`. The job fails when the
program fails. It does not compare the timings with anything, so a slow run
does not fail it.

## The comparison program (`compare/`)

`pli-compare` runs the same workload against several key-value stores, one
after the other, and prints one table with a row for each store. These are
the stores the program knows, by the name each has in `--stores` and in the
table:

| Name | The store | In the default list |
| --- | --- | --- |
| `pli` | the portable store of this project, `pli_local::Store` | yes |
| `memory` | a plain map in memory (a `BTreeMap` of the standard library), which shows what the work costs with no store at all | yes |
| `redb` | [redb](https://www.redb.org), a B-tree store written in Rust, the first store from outside this project: one table from a `u64` key to a value of bytes, in the one file `store.redb` in the store's folder | yes |
| `rocksdb` | [RocksDB](https://rocksdb.org), an LSM tree written in C++, the store the papers compare with; only in a program built with the feature `rocksdb`, see [With RocksDB](#with-rocksdb) | yes, in a program built with it |
| `faulty` | the plain map with a wrong value for one key; for testing the check that is described below, not for comparing | no |

redb builds quickly and on every system, so it is always part of the
program. `pli-compare` is the only crate that depends on it: the engine and
the stores never depend on a store from outside. RocksDB is not part of the
program unless it is asked for when the program is built.

Run the program in a release build, from the repository root:

```bash
cargo run --release -p pli-compare -- --pattern drifting --keys 20000 --lookups 200 --scan-widths 100,1000
cargo run --release -p pli-compare -- --stores memory,pli --pattern random --bucket-capacity 4000 --open-buckets 64
cargo run --release -p pli-compare -- --help
```

One run does this for each store, in a new folder of its own: open; put the
keys of the pattern, each with its value; close; open again; the lookups;
the scans; close. That is the timed run. Before it, the store must pass a
check.

### One store at a time

Each store runs in a process of its own. The program starts itself again
once for each store, in the order of `--stores`, with its own command line
and three options for the one store after it: `--stores` with the one
name, `--folder`, and `--result-file`. That process does the check and the
timed run of its store, prints nothing, and writes its result to the file,
which the first process reads and removes. The file is plain text: a first
line that names the format, then a name and a value on each line, then the
line `end`; `compare/src/outcome.rs` writes and reads it. It carries every
figure of the row, the spreads of the times among them: for each, the
number of times, the median, the time that 99 in 100 are at or below and
the longest, in nanoseconds.

This is done because Linux counts the bytes a process wrote and the most
memory it used for the whole process. In one shared process the numbers of
one store cannot be told from those of the others.

A store whose process fails, or ends without a result, has a row that says
`failed:` and the reason, with what the process wrote to its error output.
The other stores are still run, the last line says which stores failed,
and the exit code is 1. A store whose folder is not empty fails in this
way, for example.

With `--in-process` every store runs in the one process, as the program
did before. The bytes written and the memory are then not measured, and
the table says so. An error of a store then ends the whole run. The
library function `run` takes the same arguments, so it can be asked for
either way; without `--in-process` it starts the program that called it,
which must hand its command line to `run`, as `pli-compare` does.

### The check: the stores must agree

Numbers are only reported for a store that answers correctly: timing a
store that returns wrong or missing data would say nothing. So before a
store is timed, it runs a check, in another new folder of its own:

1. puts of `--check-keys` keys, the keys of the random pattern for the
   seed, each with a value of 1 to 32 bytes;
2. puts again to every third key, with other values;
3. a lookup of every key that is there, each followed by a lookup of a key
   that is not;
4. scans: one of every key, and sixteen of key ranges, of which every
   fourth is of a range with no key in it;
5. close, open again, and the lookups and the scans of 3 and 4 once more.

The whole check is worked out from `--seed` and `--check-keys`. Every
answer is compared with the answer of a `BTreeMap` that got the same puts;
a scan must return the same entries in the same order.

At the first answer that differs, the check of that store stops, and the
store is **left out**: the program prints which store, which operation and
which key or range, with both answers, and the store is not timed. A value
is shown with its size and its first 16 bytes in hexadecimal, and a scan
with its number of entries and three entries from the first place where
the two answers differ. The row of the store in the table has, in place of
the numbers, `left out: its answers differ from the plain map`. The other
stores are checked and timed as before. After the table, a line that starts
with `result:` names the stores that were left out; the same text is on the
error output, and the exit code is 1.

A store that is left out has a fault, or its adapter in `compare/src/` has
one: it lost a key, returned a wrong value or a key that was never put,
returned a scan in the wrong order, or did not keep its data across a
close. Its timings would be the timings of wrong work, so there are none.

The store `faulty` shows what this looks like. It is the plain map, but it
returns a wrong value for one key, the first that is put:

```bash
cargo run --release -p pli-compare -- --stores pli,faulty,memory --keys 2000 --lookups 100 --scan-widths 10,100
```

```text
workload: pattern sequential, keys 2000, seed 1, value size 100, lookups 100, scans 100 of each width, scan widths 10,100
settings of pli: bucket capacity 1000, open buckets 16, a save point at 67108864 bytes of log, writes not forced to disk
settings of faulty: the plain map of memory, with a wrong value for the first key that is put; for testing the check
settings of memory: a BTreeMap of the standard library, in memory; nothing is written to disk

the store faulty differs from the plain map: get of the key 622941039753
  the plain map: a value of 20 bytes 015896ea81f02c2d8234362a1a73309c...
  faulty:        a value of 20 bytes fe5896ea81f02c2d8234362a1a73309c...

store     puts/s  lookups/s  found median (us)  found 99 in 100 (us)  found longest (us)  not found median (us)  not found 99 in 100 (us)  not found longest (us)  scan 10 (us)  scan 10 median (us)  scan 10 99 in 100 (us)  scan 10 longest (us)  scan 100 (us)  scan 100 median (us)  scan 100 99 in 100 (us)  scan 100 longest (us)  bytes on disk  written per stored byte  most memory (KiB)  keys put  lookups found  lookups not found  scan 10 entries  scan 100 entries  found times  not found times  scan 10 times  scan 100 times
------  --------  ---------  -----------------  --------------------  ------------------  ---------------------  ------------------------  ----------------------  ------------  -------------------  ----------------------  --------------------  -------------  --------------------  -----------------------  ---------------------  -------------  -----------------------  -----------------  --------  -------------  -----------------  ---------------  ----------------  -----------  ---------------  -------------  --------------
pli       422386       5661            350.500               397.917             397.917                  0.042                     0.417                   0.417         351.5              350.625                 359.917               363.375          373.3               356.167                  711.791                714.167         250206                     2.32               2688      2000             50                 50             1000             10000           50               50            100             100
faulty  left out: its answers differ from the plain map
memory  10963890    7407407              0.084                 0.167               0.167                  0.041                     0.083                   0.083           0.5                0.334                   0.500                 1.542            2.4                 1.625                    1.958                  5.166              0                     0.00               2564      2000             50                 50             1000             10000           50               50            100             100

timings, which change from run to run: puts/s, lookups/s, found median (us), found 99 in 100 (us), found longest (us), not found median (us), not found 99 in 100 (us), not found longest (us), scan 10 (us), scan 10 median (us), scan 10 99 in 100 (us), scan 10 longest (us), scan 100 (us), scan 100 median (us), scan 100 99 in 100 (us), scan 100 longest (us)
measured from the system: bytes on disk, written per stored byte, most memory (KiB)
exact counts, the same in every run: keys put, lookups found, lookups not found, scan 10 entries, scan 100 entries, found times, not found times, scan 10 times, scan 100 times

result: 1 store was left out because its answers differ from the plain map: faulty
```

The operation is `get` or `scan`, with `after the reopen` when the store
was closed and opened again before it. When every store agrees, nothing of
the check is printed, and the exit code is 0. The unit tests in
`compare/src/check.rs` run the check against stores that are wrong in
different ways, and the end-to-end test `e2e/tests/compare_agreement.rs`
does a small run with `pli`, `memory` and `faulty`.

### The options

| Option | Default | Meaning |
| --- | --- | --- |
| `--stores` | `pli,memory,redb` | the stores, as a list of names; the rows of the table are in this order. In a program built with the feature `rocksdb` the default is `pli,memory,redb,rocksdb`. `faulty` is never in it unless it is named |
| `--check-keys` | 1000 | the number of keys of the check; the default keeps the check short. With 0 the check has no put and no lookup, and finds nothing |
| `--keys` | 100000 | the number of keys to put; no key is put twice |
| `--pattern` | `sequential` | the load pattern: `sequential`, `random` or `drifting`, the three of `pli-bench` |
| `--seed` | 1 | the seed of the random numbers; the same seed gives the same keys, values, lookups and scans |
| `--value-size` | 100 | the size of every value in bytes; the bytes of a value are worked out from its key and the seed |
| `--lookups` | 1000 | the number of point lookups, which take turns: one for a key that was certainly not put, chosen at random from 0 to just above the highest key, then one for a key that was put, chosen at random. So half of them find their key; with an odd number, the one left over finds nothing, and with no keys none finds anything |
| `--scans` | 100 | the number of scans of each width |
| `--scan-widths` | `100,10000` | the widths of the scans in keys, as a list; each at least 1 and none twice. A scan goes from a key that was put, chosen at random, up to the key this many places above it in key order, so it returns this many entries (all entries when the store has fewer) |
| `--bucket-capacity` | 1000 | for `pli`: the number of entries a bucket holds (`Options::bucket_capacity`) |
| `--open-buckets` | 16 | for `pli`: the highest number of open buckets (`Options::max_open_buckets`) |
| `--folder` | a temporary folder | a folder in which each store gets two folders of its own, which must be missing or empty: one named after the store, for the timed run, and one with `-check` after the name, for the check; they are kept after the run. Without the option they are in a temporary folder that is removed after the run |
| `--in-process` | not set | takes no value. Run every store in the one process, not each in a process of its own. The bytes written and the memory are then "not measured" |
| `--result-file` | not set | what the program gives the process of one store, with one store in `--stores` and a `--folder`: the result is written to this file and nothing is printed. Not meant to be typed |

A list is written as `a,b,c`. The keys come from the key generator of
`pli-bench`, so both programs load the same keys for the same pattern,
count and seed. Every other setting of `pli` is the default of the store: it
keeps its log and does not force a write to disk.

No store forces each write to disk in this comparison, but the stores do
not give the same promise. A confirmed write of `pli` survives the program
ending in any way, and not a power cut. For `redb`, each put is its own
write transaction, committed with `Durability::None`, the setting of redb
that does not force the commit to disk, and the close makes everything
durable. redb does not persist such a commit until a commit that is forced
to disk follows it, so the puts since the last durable commit are lost if
the program ends without close. That is weaker than `pli`; read the
`puts/s` of the two with this in mind. Every other setting of redb is its
default. The settings line of `redb` says this, and gives the version of
redb the program is built with.

The exit code is 0 when every store agreed with the plain map and was
timed. It is 1 when a store was left out or the process of a store failed:
the table of the other stores is still printed. A wrong option, a wrong
value or an unknown store name gives one line on the error output and the
exit code 2, and nothing is run. A run that fails as a whole gives one line
and the exit code 1 too, and prints no table: with `--in-process` that is,
for example, a folder that is not empty or an error of a store.

The program prints the workload, the settings of every store, the table,
and under it three lines that say which columns are timings, which are
measured from the system and which are exact counts. This is the output of
the first command of this chapter, the run with `--pattern drifting` and
the three default stores, in a program built without RocksDB:

```text
workload: pattern drifting, keys 20000, seed 1, value size 100, lookups 200, scans 100 of each width, scan widths 100,1000
settings of pli: bucket capacity 1000, open buckets 16, a save point at 67108864 bytes of log, writes not forced to disk
settings of memory: a BTreeMap of the standard library, in memory; nothing is written to disk
settings of redb: redb 5.0.1, one table from a u64 key to bytes in the file store.redb, each put its own write transaction, committed with Durability::None, which does not force it to disk; close makes everything durable; the puts since the last durable commit are lost if the program ends without close, which is weaker than pli

store    puts/s  lookups/s  found median (us)  found 99 in 100 (us)  found longest (us)  not found median (us)  not found 99 in 100 (us)  not found longest (us)  scan 100 (us)  scan 100 median (us)  scan 100 99 in 100 (us)  scan 100 longest (us)  scan 1000 (us)  scan 1000 median (us)  scan 1000 99 in 100 (us)  scan 1000 longest (us)  bytes on disk  written per stored byte  most memory (KiB)  keys put  lookups found  lookups not found  scan 100 entries  scan 1000 entries  found times  not found times  scan 100 times  scan 1000 times
------  -------  ---------  -----------------  --------------------  ------------------  ---------------------  ------------------------  ----------------------  -------------  --------------------  -----------------------  ---------------------  --------------  ---------------------  ------------------------  ----------------------  -------------  -----------------------  -----------------  --------  -------------  -----------------  ----------------  -----------------  -----------  ---------------  --------------  ---------------
pli      470201       2801            351.417               702.417             703.750                351.209                   366.291                 396.000          398.3               361.625                  719.292                726.917           856.3                836.625                  1194.250                1195.376        2501296                     2.32               3108     20000            100                100             10000             100000          100              100             100              100
memory  7581978    5783188              0.125                 0.208               0.209                  0.084                     0.167                   0.209            2.4                 1.542                    3.083                  5.542            20.9                 13.167                    22.292                  39.833              0                     0.00               5940     20000            100                100             10000             100000          100              100             100              100
redb     154434     496176              1.917                 3.292               4.667                  1.875                     5.791                   8.000           14.1                13.208                   23.333                 26.834            70.9                 56.417                   108.708                 119.875        4448256                     2.00               8324     20000            100                100             10000             100000          100              100             100              100

timings, which change from run to run: puts/s, lookups/s, found median (us), found 99 in 100 (us), found longest (us), not found median (us), not found 99 in 100 (us), not found longest (us), scan 100 (us), scan 100 median (us), scan 100 99 in 100 (us), scan 100 longest (us), scan 1000 (us), scan 1000 median (us), scan 1000 99 in 100 (us), scan 1000 longest (us)
measured from the system: bytes on disk, written per stored byte, most memory (KiB)
exact counts, the same in every run: keys put, lookups found, lookups not found, scan 100 entries, scan 1000 entries, found times, not found times, scan 100 times, scan 1000 times
```

How to read it:

- One row for each store, in the order of `--stores`. The columns are two
  or more spaces apart. A store that was left out by the check has its name
  and the reason, and no numbers. So has a store whose process failed.
- The first columns are timings. They depend on the machine and change
  from run to run. They are reported and never checked.
  - `puts/s`: puts for each second: `--keys`, divided by the time of the
    puts and of the close after them, which is when a store may write what
    it still holds in memory. The time to work out each value is in it,
    the same for every store.
  - `lookups/s`: lookups for each second, those that find their key and
    those that find nothing together. The time to check each answer is in
    it.
  - `found median (us)`, `found 99 in 100 (us)`, `found longest (us)`: how
    the times of the lookups that found their key are spread, in
    microseconds. Every lookup is timed on its own: the call of the store
    and nothing else, so the check of the answer is not in it. The median
    is the time of an ordinary lookup: half of them took that long or
    less. `99 in 100` is the time that 99 in 100 lookups are at or below:
    one lookup in a hundred took longer, and that slow one is what a user
    notices and what an average hides. `longest` is the slowest lookup of
    the run; it is one time only, so it changes most from run to run.
  - `not found median (us)`, `not found 99 in 100 (us)`,
    `not found longest (us)`: the same for the lookups that found nothing.
  - `scan W (us)`: the average time of one scan of the width W, in
    microseconds. There is one such column for each width of
    `--scan-widths`.
  - `scan W median (us)`, `scan W 99 in 100 (us)`, `scan W longest (us)`:
    how the times of the scans of the width W are spread, each scan timed
    on its own, next to their average.

  The times of a spread have three places after the point, so they go down
  to the nanosecond. Read the three together: a `99 in 100` far above the
  median means that most operations are quick and a few are slow; a
  median near the average means the times are even. In the table above,
  the median lookup of `pli` that finds its key takes 351 microseconds and
  one in a hundred takes twice that. With few times the values are coarse:
  with fewer than 100 times, `99 in 100` is the longest. A cell says
  "no times" when no operation of its kind ran, for example the scans with
  `--scans 0`.

  The rule for picking the two values: the times are sorted from the
  shortest to the longest, and the time that `k` in 100 are at or below is
  the one at place `n * k / 100`, rounded up, where `n` is the number of
  times and the first place is 1. The median is that time for `k` = 50,
  and the other value for `k` = 99. So the median of 4 times is the second
  and of 5 times the third; of 100 times, `99 in 100` is the 99th, and of
  200 times the 198th. The value is always a time that was measured: none
  is worked out between two of them. With one time, both values are that
  time. The rule is in `compare/src/spread.rs`, with tests on small lists.
- The next three columns are measured from the system. They depend on the
  store and on the system, and are not checked against a fixed value.
  - `bytes on disk`: the space the store takes after the last close: the
    sizes of all files in the store's folder, added up. Each file is asked
    for its own size; the size is not taken from the listing of the folder.
    It is measured on every system and also with `--in-process`. The plain
    map has no file: 0.
  - `written per stored byte`: the bytes the process of the store wrote
    during the puts and the close after them, divided by the bytes that
    were put: `--keys` times 8 bytes for the key and `--value-size` for the
    value. 1.00 means every byte was written once; 2.32 means the store
    wrote 2.32 bytes for each byte it was given, for example to a log and
    then to a bucket file. The bytes written are the line `wchar` of
    `/proc/self/io`: the bytes handed to Linux in write calls. They are
    counted when they are handed over, whether or not they have reached
    the disk, so bytes a store would write through a memory map are not in
    it; none of the stores does that. With `--keys 0` or keys and
    values of no bytes the cell says "nothing stored".
  - `most memory (KiB)`: the most memory the process of the store had in
    use at one time, in units of 1024 bytes: the line `VmHWM` of
    `/proc/self/status`. It is of the whole process, so the program
    itself, the keys of the workload and the check that ran before the
    timed run are in it; the row of `memory` shows what that is with all
    values held in a plain map.
  - "not measured" in one of the last two means that there is no number,
    and none was made up: the run was made with `--in-process`, or on a
    system other than Linux, or Linux did not let the program read the
    file. Do not read it as 0.
- The last columns are exact counts. They follow from the configuration
  alone, so they are the same for every store, on every machine and in
  every run. Two rows that differ in one of them mean that a store answered
  wrongly. The end-to-end test `e2e/tests/compare.rs` checks them at a small
  size, for the three stores, and for `rocksdb` too with the feature on,
  and checks the bytes on disk against the folder of each store.
  - `keys put`: the keys that were put: `--keys`.
  - `lookups found`: the lookups that found their key, with the value
    worked out from the key: half of `--lookups`, rounded down. A lookup
    that returns another value ends the run with an error.
  - `lookups not found`: the lookups that found nothing: the other half.
  - `scan W entries`: the entries all scans of the width W returned
    together: `--scans` times W, or times `--keys` when there are fewer
    keys than W.
  - `found times`, `not found times`, `scan W times`: how many times were
    measured for each spread, one for each operation: as many as
    `lookups found`, as `lookups not found`, and `--scans` for each width
    (0 when there is no key to scan). They say how much is behind a median
    and a `99 in 100`.

Timings are never a reason for a test to fail. What the tests check of a
spread does not depend on the machine: the number of times equals the
number of lookups and of scans, the median is not above the `99 in 100`
time, and that time is not above the longest. The small runs of
`e2e/tests/compare.rs` check this for every store.

The jobs that run on every pull request do not run the comparison program
at a real size. It has a workflow of its own, [the comparison on
GitHub](#the-comparison-on-github). The first report made with it, at
1 million and at 10 million keys, is
[`docs/comparison-1.md`](docs/comparison-1.md); the plan it follows is in
[`docs/milestone-3.md`](docs/milestone-3.md).

### With RocksDB

RocksDB is a large C++ program, and the crate `rocksdb` compiles it from
source. So it is behind a Cargo feature of `pli-compare`, `rocksdb`, which
is off by default: `cargo build`, `cargo clippy` and `cargo test` of the
workspace do not compile RocksDB, and neither do the jobs that run on every
pull request. One workflow does, [the comparison on
GitHub](#the-comparison-on-github). Build and run with it, from the
repository root:

```bash
cargo build --release -p pli-compare --features rocksdb
cargo run --release -p pli-compare --features rocksdb -- --keys 20000 --lookups 200 --scan-widths 100,1000
```

What the build needs, besides the Rust toolchain: a C++ compiler for
RocksDB itself, and the Clang library (`libclang`, on Debian and Ubuntu the
package `libclang-dev`), with which the crate reads the C header of
RocksDB. No compression library is needed: the default features of the
crate are off. The first build compiles all of RocksDB, which took about
6 minutes for a debug build on a machine with 4 cores, and a release build
takes longer; later builds reuse it. RocksDB is only
required to build on Linux, and CI on macOS and Windows runs with the
feature off.

In a program built with the feature, `rocksdb` is the fourth store of the
default list, after `redb`. A program built without it knows the name and
refuses it with one line and the exit code 2:

```
pli-compare: the store "rocksdb" is not in this program, which was built without RocksDB: build it with cargo build --release -p pli-compare --features rocksdb
```

These are the settings of `rocksdb`, and its settings line lists them with
the version of RocksDB the program is built with:

- RocksDB's default options, with two changes only: the database is created
  when it is missing, and compression is off, because `pli` does not
  compress.
- A key is stored as its 8 bytes with the highest byte first, so that
  RocksDB's order of keys is the order of the numbers.
- The log of RocksDB is on, and no write is forced to disk. That is the
  promise of `pli`: a confirmed write survives the program ending, and not
  a power cut.
- A scan uses an iterator from the low key to the high key, both included.

The tests with RocksDB are run with the feature on. `pli-e2e` has a feature
`rocksdb` too, which turns on the one of `pli-compare`; with it the small
runs of `e2e/tests/compare.rs` have four stores:

```bash
cargo clippy -p pli-compare --features rocksdb --all-targets -- -D warnings
cargo test -p pli-compare --features rocksdb
cargo test -p pli-e2e --features rocksdb
```

### The comparison on GitHub

The workflow `Compare` (`.github/workflows/compare.yml`) runs the
comparison on one of GitHub's Linux machines, with the four stores, in a
release build with RocksDB. It is started by hand. It does not run on a
push to `main`, and of the pull requests only on one that changes
`compare/`, `Cargo.lock` or the workflow file.

To start it, open the Actions page of the repository, choose `Compare` in
the list on the left, and press "Run workflow". Or, from a terminal:

```bash
gh workflow run compare.yml -f keys=1000000
gh workflow run compare.yml -f keys=10000000 -f bucket_capacity=1000 -f open_buckets=64
```

| Input | Default | Meaning |
| --- | --- | --- |
| `keys` | 1000000 | the number of keys each store is loaded with, for each load pattern (`--keys`) |
| `bucket_capacity` | 1000 | for `pli`: the number of entries a bucket holds (`--bucket-capacity`) |
| `open_buckets` | 64 | for `pli`: the highest number of open buckets (`--open-buckets`) |

A run started by hand does this once for each of the three load patterns:
every store is checked and then loaded with the keys, each with a value of
100 bytes; then 100,000 lookups, half of them for keys that are not there,
and 1,000 scans of 100 keys and 1,000 scans of 10,000 keys. The seed is 1.
The first run after a change of `Cargo.lock` or of the Rust version
compiles RocksDB, which takes several minutes; later runs reuse the build.

To find the tables, open the run on the Actions page. Its summary page
shows the three tables, one for each load pattern, under a few lines that
give the commit, the date, the machine and the compiler. Under Artifacts
the same text can be downloaded as `compare-tables`, which holds the file
`compare-tables.txt`. The run fails when a store was left out by the check
or failed; the tables of the other stores are still there.

On a pull request that changes the comparison program, the same job first
runs the tests with RocksDB switched on, the three commands above in a
release build, and then the run at a small size: 20,000 keys, 1,000
lookups, and 100 scans of 100 keys and of 1,000 keys. Its check on the pull
request is named `compare`. It is not required for a merge by GitHub.

## C++ (`cpp/`)

Linux only. Needs `g++` with C++11, `libpq` and `libpqxx`.

```bash
cd cpp && make
```

This builds `cpp/build/pliplus_test`. The driver clears the page cache with
`sudo`, so it prompts for the sudo password when it runs
(`scripts/clearCache1.sh` and `scripts/clearCache2.sh` do the same by hand).

Settings that used to be hardcoded are in `src/tools/Settings.h` and can be
overridden through the environment:

| Variable | Default | Meaning |
| --- | --- | --- |
| `PLI_PG_CONNINFO` | `dbname=nyc-taxi-data` | libpq connection string of the source database |
| `PLI_DB_NAME` | `taxi146` | name of the PLI database folder |
| `PLI_HISTORY_BUCKETS` | `./listBuckets_sorted_2.txt` | bucket list for the historical initialization of a new IB+-Tree |

## Python (`python/`)

The code is Python 2. The library modules import each other as top-level
names, so `python/pli` has to be on `sys.path`; every script in
`python/experiments` does that by importing `_setup_path` first.

The scripts open their data files by bare name, so run them from the folder
that holds the data:

```bash
cd data/pli && python2 ../../python/experiments/Evaluation_1.py
```

PostgreSQL settings are in `python/experiments/db_config.py`
(`PLI_NYC_TAXI_DB`, `PLI_BIGDATA_DB`, `PLI_DB_USER`, `PLI_DB_HOST`).

## Credentials

No password is stored in the code. Both the C++ driver and the Python scripts
go through libpq, which reads the password from `PGPASSWORD` or `~/.pgpass`.
