//! The rows of one projection of a table: in open buckets in memory, and
//! in column files on disk.
//!
//! A projection keeps its rows in an [`OpenBuckets`] of the engine, of the
//! key type of its indexed column: `i64` for `int`, [`FloatKey`] for
//! `float`, `String` for `text`. The kind is chosen from the description
//! when the table is made or opened. A row is one entry:
//!
//! - its key is the value of the indexed column;
//! - its sequence number is the row number;
//! - its value is the other columns of the projection, as the bytes below.
//!
//! A bucket takes every entry it is given, so rows with equal indexed
//! values are all kept. An indexed `float` of `-0.0` is kept as `0.0`,
//! since a [`FloatKey`] has one zero.
//!
//! # A full bucket
//!
//! A bucket that is full is written into the folder of the table as one
//! column file, with the row numbers and every column of the projection,
//! the indexed one too, in the order of the projection. The rows of a file
//! are in the order of their indexed value, and rows with equal values in
//! the order of their row numbers. The lowest and the highest indexed
//! value of the file go into the [`IntervalIndex`] of the projection, under
//! the number of the file, and the range of the bucket is split as
//! [`OpenBuckets::take_and_split`] does it. The bucket stays in memory
//! until its file is complete.
//!
//! # A close, and the open after it
//!
//! When the table is closed, [`ProjectionRows::write_open`] writes every
//! open bucket that holds rows as a column file in the same way, full or
//! not. No range is split then: the open buckets keep their starts.
//! [`ProjectionRows::list`] gives what the table's list holds of the
//! projection, its column files with their ranges and the starts of its
//! open buckets, and [`ProjectionRows::from_list`] makes the projection
//! again from that when the table is opened: the same files in the index,
//! and empty open buckets with the same starts. No column file is read for
//! it.
//!
//! # A range query
//!
//! [`ProjectionRows::select`] gives the rows whose indexed value is in a
//! range, with the columns that are wanted. It asks the [`IntervalIndex`]
//! for the column files whose range of indexed values overlaps the range
//! of the query, and opens no other file. The index takes a range that is
//! closed at both ends: an open end of the query is asked as the lowest or
//! the highest indexed value of all files, and a file that only touches an
//! end whose value is not included is left out afterwards, by the range of
//! the file, which the projection keeps under the number of the file. From
//! a file the indexed column is read first. The columns of the conditions
//! of the query are read only when the file has a row in the range, and
//! the row numbers and the wanted columns only when a row of the file is
//! in the range and passes every condition. No other column is read. The
//! rows of the open buckets that are in the range and pass every
//! condition are in the answer too. A range whose low end is above its
//! high end holds no row, and no file is opened for it.
//!
//! A condition is checked row by row, on the rows that are in the range:
//! the index is asked for the range alone.
//!
//! # Deleted rows
//!
//! A delete changes nothing here: no open bucket, no column file and no
//! entry of the index. The table keeps the row numbers of its deleted
//! rows and gives them to [`ProjectionRows::rows`] and
//! [`ProjectionRows::select`], which leave a row with such a number out,
//! whether it is in a column file or in an open bucket.
//!
//! # The other columns as bytes
//!
//! They are only in memory, never in a file. For each column of the
//! projection but the indexed one, in the order of the projection: one
//! byte, 0 for a missing value and 1 for a value, and after a 1 the value.
//! An `int` is 8 bytes, the `i64` in little-endian byte order. A `float`
//! is 8 bytes, its bits (`to_bits`) as a `u64`, so it keeps its bits. A
//! `text` is its length in bytes, a `u64`, and its bytes in UTF-8.

use std::cmp::Ordering;
use std::collections::{BTreeMap, BTreeSet};
use std::ops::Bound;
use std::path::Path;

use pli_engine::{
    open_column_file, write_column_file, BucketId, Column, ColumnFile, ColumnFileError,
    ColumnFilePart, ColumnType, ColumnValue, FloatKey, Interval, IntervalIndex, Key, OpenBuckets,
    COLUMN_FILE_TEMPORARY_SUFFIX,
};

use crate::query::Condition;
use crate::table_list::{indexed_type, KeyedList, ProjectionList};
use crate::{Description, End, Error, Options, Projection, Row, Value};

/// What the range queries of a table have read from its column files.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub(crate) struct SelectCounts {
    /// The column files that were opened.
    pub(crate) files: u64,
    /// The bytes that were read from them.
    pub(crate) bytes: u64,
}

/// What a query asks of a projection. The query was checked: the values
/// of the two ends have the type of the indexed column, and the value of
/// a condition has the type of its column.
#[derive(Debug, Clone, Copy)]
pub(crate) struct Asked<'a> {
    /// The low end of the range of the indexed value.
    pub(crate) low: &'a End,
    /// The high end of the range.
    pub(crate) high: &'a End,
    /// The conditions, each with the position of its column in the
    /// projection.
    pub(crate) conditions: &'a [(usize, &'a Condition)],
    /// The positions in the projection of the columns of the answer, in
    /// the order of the answer.
    pub(crate) wanted: &'a [usize],
}

/// The value of one row of a column that was read from a column file.
fn value_of(value: Option<ColumnValue<'_>>) -> Value {
    match value {
        None => Value::Missing,
        Some(ColumnValue::Int(number)) => Value::Int(number),
        Some(ColumnValue::Float(number)) => Value::Float(number),
        Some(ColumnValue::Text(text)) => Value::Text(text.to_string()),
    }
}

/// Whether `key` is not below the low end `low` of a range.
fn not_below<K: Ord>(low: &Bound<K>, key: &K) -> bool {
    match low {
        Bound::Unbounded => true,
        Bound::Included(low) => key >= low,
        Bound::Excluded(low) => key > low,
    }
}

/// Whether `key` is not above the high end `high` of a range.
fn not_above<K: Ord>(high: &Bound<K>, key: &K) -> bool {
    match high {
        Bound::Unbounded => true,
        Bound::Included(high) => key <= high,
        Bound::Excluded(high) => key < high,
    }
}

/// Whether the range from `low` to `high` can hold no key: its low end is
/// above its high end, or the two are one value that is not included at
/// both ends.
fn holds_no_key<K: Ord>(low: &Bound<K>, high: &Bound<K>) -> bool {
    match (low, high) {
        (Bound::Unbounded, _) | (_, Bound::Unbounded) => false,
        (Bound::Included(low), Bound::Included(high)) => low > high,
        (
            Bound::Included(low) | Bound::Excluded(low),
            Bound::Included(high) | Bound::Excluded(high),
        ) => low >= high,
    }
}

/// What the name of every column file of a table starts with.
const COLUMN_FILE_PREFIX: &str = "columns-";

/// The number of the column file with the name `name`. `None` for every
/// other name, that of a column file that is being written too.
pub(crate) fn column_file_number(name: &str) -> Option<u64> {
    name.strip_prefix(COLUMN_FILE_PREFIX)
        .filter(|digits| digits.bytes().all(|byte| byte.is_ascii_digit()))
        .and_then(|digits| digits.parse().ok())
        .filter(|&number| column_file_name(number) == name)
}

/// The name of the column file with the number `number`: `columns-` and
/// the number in six digits.
pub(crate) fn column_file_name(number: u64) -> String {
    format!("{COLUMN_FILE_PREFIX}{number:06}")
}

/// Whether `name` is the name of a column file, or the name a column file
/// has while it is written: exactly what [`column_file_name`] gives for a
/// number, with or without `.tmp` at the end.
pub(crate) fn is_column_file_name(name: &str) -> bool {
    let name = name
        .strip_suffix(COLUMN_FILE_TEMPORARY_SUFFIX)
        .unwrap_or(name);
    column_file_number(name).is_some()
}

/// A key type of the engine that is the value of an indexed column.
trait IndexedKey: Key {
    /// The key of a value. `None` for a value of another type, and for a
    /// value no key can be: a `float` that is "not a number".
    fn of_value(value: &Value) -> Option<Self>;

    /// The value of the key.
    fn to_value(&self) -> Value;
}

impl IndexedKey for i64 {
    fn of_value(value: &Value) -> Option<i64> {
        match value {
            Value::Int(number) => Some(*number),
            _ => None,
        }
    }

    fn to_value(&self) -> Value {
        Value::Int(*self)
    }
}

impl IndexedKey for FloatKey {
    fn of_value(value: &Value) -> Option<FloatKey> {
        match value {
            Value::Float(number) => FloatKey::new(*number),
            _ => None,
        }
    }

    fn to_value(&self) -> Value {
        Value::Float(self.get())
    }
}

impl IndexedKey for String {
    fn of_value(value: &Value) -> Option<String> {
        match value {
            Value::Text(text) => Some(text.clone()),
            _ => None,
        }
    }

    fn to_value(&self) -> Value {
        Value::Text(self.clone())
    }
}

/// The columns of a projection: their types, and which one is indexed.
#[derive(Debug, Clone)]
struct Layout {
    /// The type of every column of the projection, in its order.
    types: Vec<ColumnType>,
    /// The position of the indexed column among the columns of the
    /// projection.
    indexed: usize,
}

impl Layout {
    /// The bytes of the other columns of a row: see the top of this
    /// module. `values` are the values of the projection, in its order.
    fn encode_others(&self, values: &[&Value]) -> Vec<u8> {
        let mut bytes = Vec::new();
        for (position, value) in values.iter().enumerate() {
            if position == self.indexed {
                continue;
            }
            match value {
                Value::Missing => bytes.push(0),
                Value::Int(number) => {
                    bytes.push(1);
                    bytes.extend_from_slice(&number.to_le_bytes());
                }
                Value::Float(number) => {
                    bytes.push(1);
                    bytes.extend_from_slice(&number.to_bits().to_le_bytes());
                }
                Value::Text(text) => {
                    bytes.push(1);
                    let length = text.len() as u64;
                    bytes.extend_from_slice(&length.to_le_bytes());
                    bytes.extend_from_slice(text.as_bytes());
                }
            }
        }
        bytes
    }

    /// The values of a row, in the order of the projection, from the value
    /// of its indexed column and the bytes [`Layout::encode_others`] made
    /// of the others.
    ///
    /// # Panics
    ///
    /// When the bytes are not those of this projection. They never leave
    /// the memory, so that is an error of this module.
    fn decode(&self, indexed: Value, mut bytes: &[u8]) -> Vec<Value> {
        fn take<'a>(bytes: &mut &'a [u8], length: usize) -> &'a [u8] {
            let (taken, rest) = bytes.split_at(length);
            *bytes = rest;
            taken
        }
        fn take_8(bytes: &mut &[u8]) -> [u8; 8] {
            take(bytes, 8).try_into().expect("8 bytes")
        }
        let mut indexed = Some(indexed);
        let mut values = Vec::with_capacity(self.types.len());
        for (position, column_type) in self.types.iter().enumerate() {
            if position == self.indexed {
                values.push(indexed.take().expect("one indexed column"));
            } else if take(&mut bytes, 1)[0] == 0 {
                values.push(Value::Missing);
            } else {
                values.push(match column_type {
                    ColumnType::Int => Value::Int(i64::from_le_bytes(take_8(&mut bytes))),
                    ColumnType::Float => {
                        Value::Float(f64::from_bits(u64::from_le_bytes(take_8(&mut bytes))))
                    }
                    ColumnType::Text => {
                        let length = u64::from_le_bytes(take_8(&mut bytes));
                        let text = take(&mut bytes, length as usize);
                        Value::Text(String::from_utf8(text.to_vec()).expect("a text"))
                    }
                });
            }
        }
        values
    }

    /// The order of two rows of the projection: by the indexed value, and
    /// rows with equal values by their row numbers.
    fn compare(&self, one: &Row, other: &Row) -> Ordering {
        let by_value = match (&one.values[self.indexed], &other.values[self.indexed]) {
            (Value::Int(one), Value::Int(other)) => one.cmp(other),
            // No indexed value is "not a number", and none is `-0.0`.
            (Value::Float(one), Value::Float(other)) => one.total_cmp(other),
            (Value::Text(one), Value::Text(other)) => one.cmp(other),
            _ => unreachable!("the indexed values of a projection have its one type"),
        };
        by_value.then(one.number.cmp(&other.number))
    }

    /// The columns of a column file with the rows `rows`, in their order.
    fn columns_of(&self, rows: &[Row]) -> Vec<Column> {
        self.types
            .iter()
            .enumerate()
            .map(|(position, column_type)| {
                let values = rows.iter().map(|row| &row.values[position]);
                match column_type {
                    ColumnType::Int => Column::from_ints(values.map(|value| match value {
                        Value::Int(number) => Some(*number),
                        _ => None,
                    })),
                    ColumnType::Float => Column::from_floats(values.map(|value| match value {
                        Value::Float(number) => Some(*number),
                        _ => None,
                    })),
                    ColumnType::Text => Column::from_texts(values.map(|value| match value {
                        Value::Text(text) => Some(text.as_str()),
                        _ => None,
                    })),
                }
            })
            .collect()
    }
}

/// The open buckets and the range index of a projection whose indexed
/// column has the key type `K`.
#[derive(Debug, Clone)]
struct Keyed<K: Key> {
    open: OpenBuckets<K>,
    /// The lowest and the highest indexed value of every column file of
    /// the projection, under the number of the file.
    index: IntervalIndex<K>,
    /// The same range of every column file, by the number of the file. A
    /// range query looks a file up here that the index gave it.
    ranges: BTreeMap<u64, Interval<K>>,
    /// The lowest and the highest indexed value of all column files of the
    /// projection. `None` while it has no file.
    all_files: Option<Interval<K>>,
}

impl<K: IndexedKey> Keyed<K> {
    fn new(options: &Options) -> Keyed<K> {
        Keyed {
            open: OpenBuckets::new(options.max_open_buckets, options.bucket_rows),
            index: IntervalIndex::new(),
            ranges: BTreeMap::new(),
            all_files: None,
        }
    }

    /// The open buckets and the index a projection had when `list` was
    /// written: its column files in the index, and empty open buckets with
    /// the starts of the list. The list was checked when it was read.
    fn from_list(list: KeyedList<K>, options: &Options) -> Keyed<K> {
        let open =
            OpenBuckets::from_starts(list.starts, options.max_open_buckets, options.bucket_rows)
                .expect("the starts of a list that was read are in ascending order");
        let mut keyed = Keyed {
            open,
            index: IntervalIndex::new(),
            ranges: BTreeMap::new(),
            all_files: None,
        };
        for (number, interval) in list.files {
            keyed.add_file(number, interval);
        }
        keyed
    }

    /// What the table's list holds of the projection, whose column files
    /// have the numbers `files`, in the order they were written.
    fn list(&self, files: &[u64]) -> KeyedList<K> {
        KeyedList {
            files: files
                .iter()
                .map(|number| (*number, self.ranges[number].clone()))
                .collect(),
            starts: self.open.starts().to_vec(),
        }
    }

    /// Takes the column file with the number `number` into the index, with
    /// `interval`, its lowest and highest indexed value.
    fn add_file(&mut self, number: u64, interval: Interval<K>) {
        self.index.insert(interval.clone(), BucketId(number));
        self.all_files = Some(match &self.all_files {
            None => interval.clone(),
            Some(all) => Interval::new(
                all.low().min(interval.low()).clone(),
                all.high().max(interval.high()).clone(),
            )
            .expect("the lowest value is not above the highest"),
        });
        self.ranges.insert(number, interval);
    }

    /// The end of a range as a bound of keys. The end was checked: its
    /// value has the type of the indexed column.
    fn bound(end: &End) -> Bound<K> {
        let key = |value| K::of_value(value).expect("the end was checked");
        match end {
            End::Open => Bound::Unbounded,
            End::Included(value) => Bound::Included(key(value)),
            End::NotIncluded(value) => Bound::Excluded(key(value)),
        }
    }

    /// The numbers of the column files whose range of indexed values
    /// overlaps the range from `low` to `high`, in ascending order. The
    /// index is asked for them.
    fn files_in(&self, low: &Bound<K>, high: &Bound<K>) -> Vec<u64> {
        let Some(all_files) = &self.all_files else {
            return Vec::new();
        };
        // The index takes a range that is closed at both ends.
        let from = match low {
            Bound::Unbounded => all_files.low(),
            Bound::Included(low) | Bound::Excluded(low) => low,
        };
        let to = match high {
            Bound::Unbounded => all_files.high(),
            Bound::Included(high) | Bound::Excluded(high) => high,
        };
        let Some(asked) = Interval::new(from.clone(), to.clone()) else {
            // The range ends below the lowest value of all files, or
            // starts above the highest.
            return Vec::new();
        };
        let mut files: Vec<u64> = self
            .index
            .search(&asked)
            .into_iter()
            .map(|id| id.0)
            .filter(|number| {
                // A file that only touches an end that is not included
                // holds no row of the range.
                let range = &self.ranges[number];
                not_below(low, range.high()) && not_above(high, range.low())
            })
            .collect();
        files.sort_unstable();
        files.dedup();
        files
    }

    /// The rows whose indexed value is in the range of `asked` and that
    /// pass every condition of it, with its wanted columns in their
    /// order: see the top of this module. The rows are sorted by the
    /// indexed value and then by the row number. A row whose number is in
    /// `deleted` is left out.
    fn select(
        &self,
        layout: &Layout,
        folder: &Path,
        asked: &Asked<'_>,
        deleted: &BTreeSet<u64>,
        counts: &mut SelectCounts,
    ) -> Result<Vec<Row>, Error> {
        let (low, high) = (Self::bound(asked.low), Self::bound(asked.high));
        if holds_no_key(&low, &high) {
            return Ok(Vec::new());
        }
        let mut found: Vec<(K, Row)> = Vec::new();
        for number in self.files_in(&low, &high) {
            let mut file = open_column_file(folder.join(column_file_name(number)))?;
            counts.files += 1;
            let read = Self::select_from_file(
                &mut file,
                layout,
                (&low, &high),
                asked,
                deleted,
                &mut found,
            );
            counts.bytes += file.bytes_read();
            read?;
        }
        for bucket in self.open.buckets() {
            for entry in bucket.entries() {
                let key = entry.key();
                if !(not_below(&low, key) && not_above(&high, key)) {
                    continue;
                }
                if deleted.contains(&entry.sequence()) {
                    continue;
                }
                let others = entry.value().expect("a row is a put");
                let all = layout.decode(key.to_value(), others);
                let passes =
                    |(position, condition): &(usize, &Condition)| condition.passes(&all[*position]);
                if !asked.conditions.iter().all(passes) {
                    continue;
                }
                let values = asked.wanted.iter().map(|&position| all[position].clone());
                let row = Row {
                    number: entry.sequence(),
                    values: values.collect(),
                };
                found.push((key.clone(), row));
            }
        }
        found.sort_by(|(one_key, one), (other_key, other)| {
            one_key.cmp(other_key).then(one.number.cmp(&other.number))
        });
        Ok(found.into_iter().map(|(_, row)| row).collect())
    }

    /// Adds the rows of one column file that are in the range and pass
    /// every condition of `asked` to `found`. The indexed column is read
    /// first; the columns of the conditions only when a row of the file
    /// is in the range; the row numbers only when such a row passes every
    /// condition, and the wanted columns only when such a row is not in
    /// `deleted`.
    fn select_from_file(
        file: &mut ColumnFile,
        layout: &Layout,
        (low, high): (&Bound<K>, &Bound<K>),
        asked: &Asked<'_>,
        deleted: &BTreeSet<u64>,
        found: &mut Vec<(K, Row)>,
    ) -> Result<(), Error> {
        let wanted = asked.wanted;
        let indexed = file.read_column(layout.indexed)?;
        let mut in_range: Vec<(usize, K)> = Vec::new();
        for at in 0..indexed.rows() {
            // Every row of a column file has an indexed value.
            let key = K::of_value(&value_of(indexed.value(at))).ok_or(
                ColumnFileError::WrongContent(ColumnFilePart::Column(layout.indexed)),
            )?;
            if not_below(low, &key) && not_above(high, &key) {
                in_range.push((at, key));
            }
        }
        if in_range.is_empty() {
            return Ok(());
        }
        // Each column is read once, and the indexed one not again.
        let mut columns: Vec<Option<Column>> = layout.types.iter().map(|_| None).collect();
        columns[layout.indexed] = Some(indexed);
        for &(position, _) in asked.conditions {
            if columns[position].is_none() {
                columns[position] = Some(file.read_column(position)?);
            }
        }
        in_range.retain(|(at, _)| {
            asked.conditions.iter().all(|(position, condition)| {
                let column = columns[*position].as_ref().expect("the column was read");
                condition.passes(&value_of(column.value(*at)))
            })
        });
        if in_range.is_empty() {
            return Ok(());
        }
        let row_numbers = file.read_row_numbers()?;
        in_range.retain(|(at, _)| !deleted.contains(&row_numbers[*at]));
        if in_range.is_empty() {
            return Ok(());
        }
        for &position in wanted {
            if columns[position].is_none() {
                columns[position] = Some(file.read_column(position)?);
            }
        }
        for (at, key) in in_range {
            let values = wanted.iter().map(|&position| {
                let column = columns[position].as_ref().expect("the column was read");
                value_of(column.value(at))
            });
            let row = Row {
                number: row_numbers[at],
                values: values.collect(),
            };
            found.push((key, row));
        }
        Ok(())
    }

    /// Adds a row to the open bucket that owns its indexed value. A bucket
    /// this fills stays in place until [`Keyed::write_full`] has written it.
    fn add(&mut self, indexed: &Value, row_number: u64, others: &[u8]) {
        let key = K::of_value(indexed).expect("the row was checked");
        self.open
            .add_put(key, row_number, others)
            .expect("a full bucket is written before a row is added");
    }

    /// The rows of the open bucket at `at`, in no order. A row whose
    /// number is in `deleted` is left out.
    fn rows_of_bucket(
        &self,
        layout: &Layout,
        at: usize,
        deleted: &BTreeSet<u64>,
        rows: &mut Vec<Row>,
    ) {
        for entry in self.open.bucket(at).entries() {
            if deleted.contains(&entry.sequence()) {
                continue;
            }
            let others = entry.value().expect("a row is a put");
            rows.push(Row {
                number: entry.sequence(),
                values: layout.decode(entry.key().to_value(), others),
            });
        }
    }

    /// The number of rows that fills the open bucket with the least room.
    fn room(&self) -> usize {
        let buckets = self.open.buckets().iter();
        buckets
            .map(|bucket| bucket.capacity().saturating_sub(bucket.len()))
            .min()
            .unwrap_or(0)
    }

    /// The rows of every open bucket, in no order. A row whose number is
    /// in `deleted` is left out.
    fn open_rows(&self, layout: &Layout, deleted: &BTreeSet<u64>, rows: &mut Vec<Row>) {
        for at in 0..self.open.count() {
            self.rows_of_bucket(layout, at, deleted, rows);
        }
    }

    /// Writes every open bucket that is full as one column file, as the
    /// top of this module says. A file takes the number `next_file` and
    /// counts it up, and its number is added to `files`. When a file
    /// cannot be written, its bucket stays as it is, full.
    fn write_full(
        &mut self,
        layout: &Layout,
        folder: &Path,
        files: &mut Vec<u64>,
        next_file: &mut u64,
    ) -> Result<(), Error> {
        while let Some(at) = self.open.buckets().iter().position(|b| b.is_full()) {
            self.write_bucket(at, layout, folder, files, next_file)?;
            self.open.take_and_split(at);
        }
        Ok(())
    }

    /// Writes every open bucket that holds rows as one column file, full
    /// or not, for a close. No range is split: every open bucket is empty
    /// after it and has the start it had. The numbers are given as
    /// [`Keyed::write_full`] gives them. When a file cannot be written,
    /// its bucket stays as it is.
    fn write_open(
        &mut self,
        layout: &Layout,
        folder: &Path,
        files: &mut Vec<u64>,
        next_file: &mut u64,
    ) -> Result<(), Error> {
        for at in 0..self.open.count() {
            if !self.open.bucket(at).is_empty() {
                self.write_bucket(at, layout, folder, files, next_file)?;
                self.open.take(at);
            }
        }
        Ok(())
    }

    /// Writes the rows of the open bucket at `at`, which holds a row, as
    /// the column file with the number `next_file`, takes the file into
    /// the index, adds its number to `files` and counts `next_file` up.
    /// The bucket stays as it is: the caller takes it out. A row that was
    /// deleted is written as every other row: a delete changes no file.
    fn write_bucket(
        &mut self,
        at: usize,
        layout: &Layout,
        folder: &Path,
        files: &mut Vec<u64>,
        next_file: &mut u64,
    ) -> Result<(), Error> {
        let mut rows = Vec::with_capacity(self.open.bucket(at).len());
        self.rows_of_bucket(layout, at, &BTreeSet::new(), &mut rows);
        rows.sort_by(|one, other| layout.compare(one, other));
        let row_numbers: Vec<u64> = rows.iter().map(|row| row.number).collect();
        write_column_file(
            folder.join(column_file_name(*next_file)),
            &row_numbers,
            &layout.columns_of(&rows),
        )?;
        let interval = self
            .open
            .bucket(at)
            .interval()
            .expect("the bucket holds a row");
        self.add_file(*next_file, interval);
        files.push(*next_file);
        *next_file += 1;
        Ok(())
    }
}

/// The kind of a projection: the key type of its indexed column.
#[derive(Debug, Clone)]
enum Kind {
    Int(Keyed<i64>),
    Float(Keyed<FloatKey>),
    Text(Keyed<String>),
}

/// Runs `$body` on the `Keyed` of a `Kind`, whatever its key type.
macro_rules! with_keyed {
    ($kind:expr, $keyed:ident => $body:expr) => {
        match $kind {
            Kind::Int($keyed) => $body,
            Kind::Float($keyed) => $body,
            Kind::Text($keyed) => $body,
        }
    };
}

/// The rows of one projection. See the top of this module.
#[derive(Debug, Clone)]
pub(crate) struct ProjectionRows {
    /// The position in the table of every column of the projection, in the
    /// order of the projection.
    columns: Vec<usize>,
    layout: Layout,
    kind: Kind,
    /// The numbers of the column files of the projection, in the order
    /// they were written.
    files: Vec<u64>,
}

impl ProjectionRows {
    /// The rows of the projection `projection` of a table with the
    /// description `description`: none yet.
    pub(crate) fn new(
        description: &Description,
        projection: &Projection,
        options: &Options,
    ) -> ProjectionRows {
        let position_in_table = |name: &str| {
            description
                .columns()
                .iter()
                .position(|column| column.name() == name)
                .expect("a projection names columns of its table")
        };
        let columns: Vec<usize> = projection
            .columns()
            .iter()
            .map(|name| position_in_table(name))
            .collect();
        let types: Vec<ColumnType> = columns
            .iter()
            .map(|&at| description.columns()[at].column_type())
            .collect();
        let indexed = projection
            .columns()
            .iter()
            .position(|name| name == projection.indexed())
            .expect("the indexed column is a column of its projection");
        let kind = match types[indexed] {
            ColumnType::Int => Kind::Int(Keyed::new(options)),
            ColumnType::Float => Kind::Float(Keyed::new(options)),
            ColumnType::Text => Kind::Text(Keyed::new(options)),
        };
        ProjectionRows {
            columns,
            layout: Layout { types, indexed },
            kind,
            files: Vec::new(),
        }
    }

    /// The rows of the projection `projection` as they were when `list`
    /// was written: its rows are in the column files of the list, and its
    /// open buckets are empty and have the starts of the list. The list is
    /// one that was read with `description`, so it has the key type of
    /// the indexed column.
    pub(crate) fn from_list(
        description: &Description,
        projection: &Projection,
        options: &Options,
        list: ProjectionList,
    ) -> ProjectionRows {
        debug_assert_eq!(
            indexed_type(description, projection),
            match &list {
                ProjectionList::Int(_) => ColumnType::Int,
                ProjectionList::Float(_) => ColumnType::Float,
                ProjectionList::Text(_) => ColumnType::Text,
            }
        );
        let mut rows = ProjectionRows::new(description, projection, options);
        rows.files = list.file_numbers();
        rows.kind = match list {
            ProjectionList::Int(list) => Kind::Int(Keyed::from_list(list, options)),
            ProjectionList::Float(list) => Kind::Float(Keyed::from_list(list, options)),
            ProjectionList::Text(list) => Kind::Text(Keyed::from_list(list, options)),
        };
        rows
    }

    /// What the table's list holds of the projection: its column files
    /// with their ranges, and the starts of its open buckets.
    pub(crate) fn list(&self) -> ProjectionList {
        match &self.kind {
            Kind::Int(keyed) => ProjectionList::Int(keyed.list(&self.files)),
            Kind::Float(keyed) => ProjectionList::Float(keyed.list(&self.files)),
            Kind::Text(keyed) => ProjectionList::Text(keyed.list(&self.files)),
        }
    }

    /// Writes every open bucket that holds rows into `folder` as one
    /// column file, full or not. See [`Keyed::write_open`].
    pub(crate) fn write_open(&mut self, folder: &Path, next_file: &mut u64) -> Result<(), Error> {
        let (layout, files) = (&self.layout, &mut self.files);
        with_keyed!(&mut self.kind, keyed => keyed.write_open(layout, folder, files, next_file))
    }

    /// The numbers of the column files of the projection, in the order
    /// they were written.
    pub(crate) fn files(&self) -> &[u64] {
        &self.files
    }

    /// Adds the row with the number `row_number` and the values `values`,
    /// which are those of every column of the table and were checked. No
    /// file is written: [`ProjectionRows::write_full`] does that.
    pub(crate) fn add(&mut self, row_number: u64, values: &[Value]) {
        let own: Vec<&Value> = self.columns.iter().map(|&at| &values[at]).collect();
        let others = self.layout.encode_others(&own);
        let indexed = own[self.layout.indexed];
        with_keyed!(&mut self.kind, keyed => keyed.add(indexed, row_number, &others));
    }

    /// Writes every open bucket that is full into `folder` as one column
    /// file. See [`Keyed::write_full`].
    pub(crate) fn write_full(&mut self, folder: &Path, next_file: &mut u64) -> Result<(), Error> {
        let (layout, files) = (&self.layout, &mut self.files);
        with_keyed!(&mut self.kind, keyed => keyed.write_full(layout, folder, files, next_file))
    }

    /// The number of rows that fills the open bucket with the least room:
    /// fewer rows than this fill no bucket, so no file is written for them.
    pub(crate) fn room(&self) -> usize {
        with_keyed!(&self.kind, keyed => keyed.room())
    }

    /// The number of column files of the projection.
    pub(crate) fn file_count(&self) -> usize {
        self.files.len()
    }

    /// Every row of the projection, from its column files in `folder` and
    /// from its open buckets, with all its columns in their order, sorted
    /// by the indexed value and then by the row number. A row whose
    /// number is in `deleted` is left out.
    pub(crate) fn rows(&self, folder: &Path, deleted: &BTreeSet<u64>) -> Result<Vec<Row>, Error> {
        let mut rows = Vec::new();
        for &number in &self.files {
            let mut file = open_column_file(folder.join(column_file_name(number)))?;
            let row_numbers = file.read_row_numbers()?;
            let columns = (0..file.column_count())
                .map(|position| file.read_column(position))
                .collect::<Result<Vec<Column>, _>>()?;
            for (at, &number) in row_numbers.iter().enumerate() {
                if deleted.contains(&number) {
                    continue;
                }
                let values = columns
                    .iter()
                    .map(|column| value_of(column.value(at)))
                    .collect();
                rows.push(Row { number, values });
            }
        }
        with_keyed!(&self.kind, keyed => keyed.open_rows(&self.layout, deleted, &mut rows));
        rows.sort_by(|one, other| self.layout.compare(one, other));
        Ok(rows)
    }

    /// The rows of the projection whose indexed value is in the range of
    /// `asked` and that pass every condition of it, with its wanted
    /// columns in their order, sorted by the indexed value and then by
    /// the row number. A row whose number is in `deleted` is left out.
    /// What is read from the column files is added to `counts`. See the
    /// top of this module.
    pub(crate) fn select(
        &self,
        folder: &Path,
        asked: &Asked<'_>,
        deleted: &BTreeSet<u64>,
        counts: &mut SelectCounts,
    ) -> Result<Vec<Row>, Error> {
        let layout = &self.layout;
        with_keyed!(&self.kind, keyed => {
            keyed.select(layout, folder, asked, deleted, counts)
        })
    }

    /// The position of the indexed column among the columns of the
    /// projection.
    #[cfg(test)]
    pub(crate) fn indexed_position(&self) -> usize {
        self.layout.indexed
    }

    /// The number of open buckets of the projection.
    #[cfg(test)]
    pub(crate) fn open_bucket_count(&self) -> usize {
        with_keyed!(&self.kind, keyed => keyed.open.count())
    }

    /// The numbers of the column files whose range of indexed values holds
    /// `value`, in ascending order.
    #[cfg(test)]
    pub(crate) fn files_with(&self, value: &Value) -> Vec<u64> {
        fn search<K: IndexedKey>(keyed: &Keyed<K>, value: &Value) -> Vec<u64> {
            let key = K::of_value(value).expect("a value of the indexed column");
            let interval = pli_engine::Interval::new(key.clone(), key).expect("an interval");
            let mut files: Vec<u64> = keyed
                .index
                .search(&interval)
                .into_iter()
                .map(|id| id.0)
                .collect();
            files.sort_unstable();
            files
        }
        with_keyed!(&self.kind, keyed => search(keyed, value))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn only_the_name_of_a_column_file_with_or_without_tmp_is_one() {
        for name in [
            "columns-000000",
            "columns-000001",
            "columns-000001.tmp",
            "columns-999999",
            "columns-1000000",
            "columns-1234567.tmp",
            "columns-18446744073709551615",
        ] {
            assert!(is_column_file_name(name), "{name}");
        }
        for name in [
            "",
            "columns-",
            "columns-.tmp",
            "columns-1",
            "columns-00001",
            "columns-0000001",
            "columns-+00001",
            "columns--00001",
            "columns-000001 ",
            "columns-000001.bak",
            "columns-000001.tmp.tmp",
            "columns-00000a",
            "columns-notes.txt",
            "columns-backup",
            "columns-18446744073709551616",
            "Columns-000001",
            "xcolumns-000001",
            "000001",
        ] {
            assert!(!is_column_file_name(name), "{name}");
        }
    }

    #[test]
    fn the_number_of_a_column_file_is_read_from_its_name_alone() {
        assert_eq!(column_file_number("columns-000001"), Some(1));
        assert_eq!(column_file_number("columns-123456"), Some(123_456));
        assert_eq!(column_file_number("columns-1234567"), Some(1_234_567));
        for name in ["columns-000001.tmp", "columns-1", "columns-+00001", "lock"] {
            assert_eq!(column_file_number(name), None, "{name}");
        }
    }

    #[test]
    fn a_column_file_has_columns_and_a_number_of_six_digits_as_its_name() {
        assert_eq!(column_file_name(1), "columns-000001");
        assert_eq!(column_file_name(123_456), "columns-123456");
        assert_eq!(column_file_name(1_234_567), "columns-1234567");
    }

    #[test]
    fn the_other_columns_come_back_from_their_bytes() {
        let layout = Layout {
            types: vec![
                ColumnType::Text,
                ColumnType::Int,
                ColumnType::Float,
                ColumnType::Int,
                ColumnType::Text,
                ColumnType::Float,
            ],
            indexed: 1,
        };
        let rows = [
            vec![
                Value::Text("a text, ü".to_string()),
                Value::Int(7),
                Value::Float(-0.0),
                Value::Int(i64::MIN),
                Value::Text(String::new()),
                Value::Float(f64::NEG_INFINITY),
            ],
            vec![
                Value::Missing,
                Value::Int(-1),
                Value::Missing,
                Value::Missing,
                Value::Missing,
                Value::Missing,
            ],
        ];
        for row in rows {
            let bytes = layout.encode_others(&row.iter().collect::<Vec<_>>());
            let back = layout.decode(row[1].clone(), &bytes);
            assert_eq!(back, row);
            // A float that is not indexed keeps its bits.
            if let (Value::Float(one), Value::Float(other)) = (&back[2], &row[2]) {
                assert_eq!(one.to_bits(), other.to_bits());
            }
        }
        // A projection of its indexed column alone has no other bytes.
        let alone = Layout {
            types: vec![ColumnType::Float],
            indexed: 0,
        };
        assert!(alone.encode_others(&[&Value::Float(1.5)]).is_empty());
        assert_eq!(alone.decode(Value::Float(1.5), &[]), [Value::Float(1.5)]);
    }

    #[test]
    fn a_range_with_its_low_end_above_its_high_end_holds_no_key() {
        use Bound::{Excluded, Included, Unbounded};
        assert!(holds_no_key(&Included(5), &Included(4)));
        assert!(holds_no_key(&Excluded(5), &Excluded(4)));
        assert!(!holds_no_key(&Included(5), &Included(5)));
        // One value that is not included at both ends.
        assert!(holds_no_key(&Included(5), &Excluded(5)));
        assert!(holds_no_key(&Excluded(5), &Included(5)));
        assert!(holds_no_key(&Excluded(5), &Excluded(5)));
        assert!(!holds_no_key(&Included(4), &Excluded(5)));
        assert!(!holds_no_key(&Unbounded, &Included(i64::MIN)));
        assert!(!holds_no_key(&Excluded(i64::MAX), &Unbounded));
        assert!(!holds_no_key::<i64>(&Unbounded, &Unbounded));
    }

    #[test]
    fn a_key_is_checked_against_each_kind_of_end() {
        use Bound::{Excluded, Included, Unbounded};
        assert!(not_below(&Unbounded, &i64::MIN));
        assert!(not_below(&Included(3), &3));
        assert!(!not_below(&Excluded(3), &3));
        assert!(not_below(&Excluded(3), &4));
        assert!(!not_below(&Included(3), &2));
        assert!(not_above(&Unbounded, &i64::MAX));
        assert!(not_above(&Included(3), &3));
        assert!(!not_above(&Excluded(3), &3));
        assert!(not_above(&Excluded(3), &2));
        assert!(!not_above(&Included(3), &4));
    }

    #[test]
    fn the_key_of_an_indexed_float_has_one_zero_and_no_not_a_number() {
        let key = FloatKey::of_value(&Value::Float(-0.0)).expect("a key");
        let Value::Float(kept) = key.to_value() else {
            panic!("a float");
        };
        assert_eq!(kept.to_bits(), 0.0_f64.to_bits());
        assert!(FloatKey::of_value(&Value::Float(f64::NAN)).is_none());
        assert!(FloatKey::of_value(&Value::Int(1)).is_none());
        assert!(i64::of_value(&Value::Missing).is_none());
        assert!(String::of_value(&Value::Float(1.0)).is_none());
    }
}
