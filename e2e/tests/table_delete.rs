//! End to end: rows are deleted, and every query leaves them out.
//!
//! A table of three projections, one indexed on an `int`, one on a
//! `float` and one on a `text` column, takes inserts and deletes from a
//! fixed seed: rows are inserted, deleted by their row numbers, and
//! deleted by a range on each of the three indexed columns. The test
//! keeps a list of its own of the rows that are there, and after every
//! few steps it checks every projection against the list, through
//! `rows_of` and through `select` with and without a range.
//!
//! The buckets are small, so rows are in column files, and
//! `max_log_bytes` is small, so the table makes save points by itself:
//! deletes are in the file `deleted-rows` and in the log. The rounds:
//!
//! 1. A new table, which is dropped without a close, as after a crash of
//!    its program, and opened.
//! 2. More steps, a close and an open.
//! 3. A round of deletes alone: the bytes of every column file from
//!    before it are the same after it, and after a drop and an open.
//! 4. Rows that equal deleted rows are inserted again: they are there
//!    under new row numbers, also after a drop and an open.
//! 5. Every row is deleted, with a query with no range, and the table
//!    takes rows again.

use std::cmp::Ordering;
use std::collections::BTreeSet;
use std::fs;
use std::path::Path;

use pli_columnar::{
    ColumnType, Description, End, Options, Projection, Query, Row, Table, TableColumn, Value,
};

/// Numbers from a fixed seed, the same on every run and every system.
struct Numbers(u64);

impl Numbers {
    fn next(&mut self) -> u64 {
        // SplitMix64.
        self.0 = self.0.wrapping_add(0x9E37_79B9_7F4A_7C15);
        let mut z = self.0;
        z = (z ^ (z >> 30)).wrapping_mul(0xBF58_476D_1CE4_E5B9);
        z = (z ^ (z >> 27)).wrapping_mul(0x94D0_49BB_1331_11EB);
        z ^ (z >> 31)
    }

    fn below(&mut self, limit: u64) -> u64 {
        self.next() % limit
    }
}

/// The columns of the table: `id`, `note`, `count`, `distance`, `vendor`
/// and `fare`.
fn description() -> Description {
    Description::new(
        [
            TableColumn::new("id", ColumnType::Int),
            TableColumn::new("note", ColumnType::Text),
            TableColumn::new("count", ColumnType::Int),
            TableColumn::new("distance", ColumnType::Float),
            TableColumn::new("vendor", ColumnType::Text),
            TableColumn::new("fare", ColumnType::Float),
        ],
        [
            Projection::new("by_id", ["id", "note"], "id"),
            // The indexed column is not the first of its projection.
            Projection::new("by_distance", ["count", "distance"], "distance"),
            Projection::new("by_vendor", ["vendor", "fare"], "vendor"),
        ],
    )
    .expect("a description")
}

/// A projection as the test sees it: the name of its indexed column, its
/// columns as positions in the table, in its order, and the position in
/// the table of the indexed one.
struct Shape {
    indexed: &'static str,
    columns: [usize; 2],
    indexed_at: usize,
}

const SHAPES: [Shape; 3] = [
    Shape {
        indexed: "id",
        columns: [0, 1],
        indexed_at: 0,
    },
    Shape {
        indexed: "distance",
        columns: [2, 3],
        indexed_at: 3,
    },
    Shape {
        indexed: "vendor",
        columns: [4, 5],
        indexed_at: 4,
    },
];

/// One row. The indexed values come in no order, and many rows have equal
/// ones. About one value in four of a column that is not indexed is
/// missing.
fn random_row(numbers: &mut Numbers) -> Vec<Value> {
    let or_missing = |numbers: &mut Numbers, value: Value| {
        if numbers.below(4) == 0 {
            Value::Missing
        } else {
            value
        }
    };
    let id = Value::Int(numbers.below(3000) as i64 - 1500);
    let note = Value::Text(format!("note {}", numbers.below(100_000)));
    let count = Value::Int(numbers.below(9) as i64);
    let distance = Value::Float(match numbers.below(300) {
        0 => f64::INFINITY,
        1 => f64::NEG_INFINITY,
        step => (step as f64 - 150.0) * 0.25,
    });
    let vendor = Value::Text(match numbers.below(60) {
        0 => String::new(),
        vendor => format!("vendor {vendor:02}"),
    });
    let fare = Value::Float(numbers.below(10_000) as f64 / 8.0);
    vec![
        id,
        or_missing(numbers, note),
        or_missing(numbers, count),
        distance,
        vendor,
        or_missing(numbers, fare),
    ]
}

/// The order of two indexed values of one type.
fn compare(one: &Value, other: &Value) -> Ordering {
    match (one, other) {
        (Value::Int(one), Value::Int(other)) => one.cmp(other),
        (Value::Float(one), Value::Float(other)) => {
            one.partial_cmp(other).expect("no value is not a number")
        }
        (Value::Text(one), Value::Text(other)) => one.cmp(other),
        _ => panic!("two indexed values of one type"),
    }
}

/// Whether `value` is in the range from `low` to `high`.
fn in_range(value: &Value, low: &End, high: &End) -> bool {
    let above = match low {
        End::Open => true,
        End::Included(low) => compare(value, low) != Ordering::Less,
        End::NotIncluded(low) => compare(value, low) == Ordering::Greater,
    };
    let below = match high {
        End::Open => true,
        End::Included(high) => compare(value, high) != Ordering::Greater,
        End::NotIncluded(high) => compare(value, high) == Ordering::Less,
    };
    above && below
}

/// What `select` must give, from the list of the rows that are there: the
/// rows whose indexed value is in the range, sorted by the indexed value and
/// then by the row number, with the columns of the projection.
fn expected(there: &[(u64, Vec<Value>)], shape: &Shape, low: &End, high: &End) -> Vec<Row> {
    let mut rows: Vec<&(u64, Vec<Value>)> = there
        .iter()
        .filter(|(_, values)| in_range(&values[shape.indexed_at], low, high))
        .collect();
    rows.sort_by(|one, other| {
        compare(&one.1[shape.indexed_at], &other.1[shape.indexed_at]).then(one.0.cmp(&other.0))
    });
    rows.into_iter()
        .map(|(number, values)| Row {
            number: *number,
            values: shape.columns.iter().map(|&at| values[at].clone()).collect(),
        })
        .collect()
}

/// One of the three kinds of end, at `value`.
fn end(kind: u64, value: Value) -> End {
    match kind {
        0 => End::Open,
        1 => End::Included(value),
        _ => End::NotIncluded(value),
    }
}

const BUCKET_ROWS: usize = 16;
const MAX_OPEN_BUCKETS: usize = 5;
/// The size of the log past which the table makes a save point.
const SMALL_LOG: u64 = 4000;
/// The ranges that are asked of each projection at every check.
const RANGES: usize = 12;
/// The steps between two checks.
const STEPS_BETWEEN_CHECKS: usize = 4;

fn options() -> Options {
    Options {
        bucket_rows: BUCKET_ROWS,
        max_open_buckets: MAX_OPEN_BUCKETS,
        max_log_bytes: SMALL_LOG,
        sync_writes: false,
    }
}

fn open(folder: &Path) -> Table {
    Table::open_with(folder, options()).expect("open")
}

/// The list the test keeps of its own.
#[derive(Default)]
struct Kept {
    /// The rows that are there: the row number and the values, in the
    /// order of the row numbers.
    there: Vec<(u64, Vec<Value>)>,
    /// The rows that were deleted.
    deleted: Vec<(u64, Vec<Value>)>,
    /// The row number of the last row that was inserted.
    last: u64,
}

impl Kept {
    /// Takes the rows with these row numbers off the list of the rows
    /// that are there. Returns how many that were.
    fn delete(&mut self, numbers: &BTreeSet<u64>) -> u64 {
        let (gone, there): (Vec<_>, Vec<_>) = std::mem::take(&mut self.there)
            .into_iter()
            .partition(|(number, _)| numbers.contains(number));
        self.there = there;
        self.deleted.extend(gone.iter().cloned());
        gone.len() as u64
    }
}

/// Inserts `rows`, one at a time when it is one row and as a list
/// otherwise. Every row gets the row number after that of the row that
/// was inserted last, whether that row is deleted or not.
fn insert(table: &Table, kept: &mut Kept, rows: Vec<Vec<Value>>) {
    let given = if rows.len() == 1 {
        vec![table.insert(&rows[0]).expect("insert")]
    } else {
        table.insert_rows(&rows).expect("insert rows")
    };
    assert_eq!(given.len(), rows.len());
    for (number, values) in given.into_iter().zip(rows) {
        assert_eq!(number, kept.last + 1);
        kept.last = number;
        kept.there.push((number, values));
    }
}

/// Inserts up to twenty rows from the seed.
fn insert_new(table: &Table, numbers: &mut Numbers, kept: &mut Kept) {
    let rows = (0..numbers.below(20) + 1)
        .map(|_| random_row(numbers))
        .collect();
    insert(table, kept, rows);
}

/// Deletes rows by their row numbers: some that are there, one of them
/// twice, some that were deleted before, and some that no row has.
fn delete_by_numbers(table: &Table, numbers: &mut Numbers, kept: &mut Kept) {
    let mut asked = Vec::new();
    if !kept.there.is_empty() {
        for _ in 0..numbers.below(8) + 1 {
            asked.push(kept.there[numbers.below(kept.there.len() as u64) as usize].0);
        }
        asked.push(asked[0]);
    }
    if !kept.deleted.is_empty() {
        for _ in 0..numbers.below(3) {
            asked.push(kept.deleted[numbers.below(kept.deleted.len() as u64) as usize].0);
        }
    }
    asked.push(0);
    asked.push(kept.last + 1 + numbers.below(1000));
    let deleted = table.delete_rows(&asked).expect("delete rows");
    assert_eq!(deleted, kept.delete(&asked.iter().copied().collect()));
    assert!(deleted > 0 || kept.there.is_empty());
}

/// Deletes the rows in a range on the indexed column of `shape`, a small
/// one around rows that are there, with ends from the seed that are
/// included or not.
fn delete_by_range(table: &Table, numbers: &mut Numbers, kept: &mut Kept, shape: &Shape) {
    if kept.there.is_empty() {
        return;
    }
    let mut values: Vec<&Value> = kept
        .there
        .iter()
        .map(|(_, values)| &values[shape.indexed_at])
        .collect();
    values.sort_by(|one, other| compare(one, other));
    let from = numbers.below(values.len() as u64) as usize;
    let to = (from + numbers.below(6) as usize).min(values.len() - 1);
    // No end is open: that would delete most of the table.
    let low = end(numbers.below(2) + 1, values[from].clone());
    let high = end(numbers.below(2) + 1, values[to].clone());
    let in_the_range: BTreeSet<u64> = kept
        .there
        .iter()
        .filter(|(_, values)| in_range(&values[shape.indexed_at], &low, &high))
        .map(|(number, _)| *number)
        .collect();
    // The named columns play no part.
    let mut query = Query::new(shape.indexed).low(low).high(high);
    if numbers.below(2) == 0 {
        query = query.columns([shape.indexed]);
    }
    let deleted = table.delete(&query).expect("delete");
    assert_eq!(deleted, in_the_range.len() as u64, "{query:?}");
    assert_eq!(kept.delete(&in_the_range), deleted);
    // The same delete again finds no row.
    assert_eq!(table.delete(&query).expect("delete"), 0, "{query:?}");
}

/// Inserts rows again that equal deleted ones: each is a new row, with a
/// new row number. Returns the row numbers of the new rows with the
/// numbers of the deleted rows they equal.
fn insert_deleted_again(table: &Table, numbers: &mut Numbers, kept: &mut Kept) -> Vec<(u64, u64)> {
    let mut pairs = Vec::new();
    if kept.deleted.is_empty() {
        return pairs;
    }
    let mut rows = Vec::new();
    for _ in 0..numbers.below(6) + 1 {
        let (old, values) = &kept.deleted[numbers.below(kept.deleted.len() as u64) as usize];
        pairs.push((kept.last + 1 + rows.len() as u64, *old));
        rows.push(values.clone());
    }
    insert(table, kept, rows);
    pairs
}

/// Checks every projection of the table against the list of the test:
/// through `rows_of`, through `select` with no range, and with ranges
/// from the seed.
fn check(table: &Table, numbers: &mut Numbers, kept: &Kept) {
    assert_eq!(table.counts().deleted_rows, kept.deleted.len() as u64);
    for shape in &SHAPES {
        let whole = table.select(&Query::new(shape.indexed)).expect("select");
        let all = expected(&kept.there, shape, &End::Open, &End::Open);
        assert_eq!(whole.len(), kept.there.len(), "{}", shape.indexed);
        assert_eq!(whole, all, "{}", shape.indexed);
        let name = format!("by_{}", shape.indexed);
        assert_eq!(table.rows_of(&name).expect("rows"), all, "{name}");
        if kept.there.is_empty() {
            continue;
        }

        for _ in 0..RANGES {
            // The values of rows that are there and of deleted rows.
            let mut value = || {
                let from = if kept.deleted.is_empty() || numbers.below(2) == 0 {
                    &kept.there
                } else {
                    &kept.deleted
                };
                let row = &from[numbers.below(from.len() as u64) as usize];
                row.1[shape.indexed_at].clone()
            };
            let (mut low, mut high) = (value(), value());
            if compare(&low, &high) == Ordering::Greater {
                std::mem::swap(&mut low, &mut high);
            }
            let low = end(numbers.below(3), low);
            let high = end(numbers.below(3), high);
            let query = Query::new(shape.indexed)
                .low(low.clone())
                .high(high.clone());
            let rows = table.select(&query).expect("select");
            assert_eq!(rows, expected(&kept.there, shape, &low, &high), "{query:?}");
        }
    }
}

/// `count` steps from the seed, each an insert, a delete by row numbers,
/// a delete by a range on one of the three indexed columns, or an insert
/// of rows that equal deleted ones, with a check after every few.
fn steps(table: &Table, numbers: &mut Numbers, kept: &mut Kept, count: usize) {
    for step in 1..=count {
        match numbers.below(10) {
            0..=4 => insert_new(table, numbers, kept),
            5 => delete_by_numbers(table, numbers, kept),
            6 => delete_by_range(table, numbers, kept, &SHAPES[0]),
            7 => delete_by_range(table, numbers, kept, &SHAPES[1]),
            8 => delete_by_range(table, numbers, kept, &SHAPES[2]),
            _ => {
                insert_deleted_again(table, numbers, kept);
            }
        }
        if step % STEPS_BETWEEN_CHECKS == 0 {
            check(table, numbers, kept);
        }
    }
    check(table, numbers, kept);
}

/// The name and the bytes of every column file in `folder`, sorted by
/// name.
fn column_files(folder: &Path) -> Vec<(String, Vec<u8>)> {
    let mut files: Vec<(String, Vec<u8>)> = fs::read_dir(folder)
        .expect("read the folder")
        .map(|entry| entry.expect("an entry"))
        .filter_map(|entry| {
            let name = entry.file_name().into_string().expect("a name");
            name.starts_with("columns-")
                .then(|| (name, fs::read(entry.path()).expect("read the file")))
        })
        .collect();
    files.sort();
    files
}

/// Checks that every column file of `before` is in `folder` with the
/// same bytes.
fn unchanged(folder: &Path, before: &[(String, Vec<u8>)]) {
    let now = column_files(folder);
    for (name, bytes) in before {
        let same = now.iter().any(|(one, other)| one == name && other == bytes);
        assert!(same, "{name} was changed");
    }
}

/// The length of the log of the table in `folder`.
fn log_len(folder: &Path) -> u64 {
    fs::metadata(folder.join("log")).expect("the log").len()
}

#[test]
fn deleted_rows_are_in_no_answer_and_no_column_file_is_changed() {
    let folder = tempfile::tempdir().expect("a temporary folder");
    let folder = folder.path();
    let mut numbers = Numbers(158);
    let mut kept = Kept::default();

    // Round 1: a new table. It is dropped without a close, and opened.
    let table = Table::create_with(folder, description(), options()).expect("create");
    let empty_log = log_len(folder);
    steps(&table, &mut numbers, &mut kept, 120);
    assert!(kept.there.len() > 200, "{}", kept.there.len());
    assert!(kept.deleted.len() > 100, "{}", kept.deleted.len());
    // The table made save points by itself: deletes are in the file.
    assert!(folder.join("deleted-rows").exists());
    // And the newest one is in the log alone.
    delete_by_numbers(&table, &mut numbers, &mut kept);
    assert!(log_len(folder) > empty_log);
    assert!(log_len(folder) <= SMALL_LOG);
    drop(table);

    let table = open(folder);
    check(&table, &mut numbers, &kept);

    // Round 2: more steps, a close and an open.
    steps(&table, &mut numbers, &mut kept, 80);
    table.close().expect("close");
    assert_eq!(log_len(folder), empty_log);
    let table = open(folder);
    assert_eq!(table.counts().rows_from_log, 0);
    check(&table, &mut numbers, &kept);

    // Round 3: deletes alone, by row numbers and by a range on each
    // indexed column. No column file from before them is changed.
    let before = column_files(folder);
    assert!(before.len() > 40, "{}", before.len());
    assert_eq!(table.counts().column_files, before.len() as u64);
    let there = kept.there.len();
    for round in 0..12 {
        delete_by_numbers(&table, &mut numbers, &mut kept);
        for shape in &SHAPES {
            delete_by_range(&table, &mut numbers, &mut kept, shape);
        }
        if round % 3 == 2 {
            check(&table, &mut numbers, &kept);
            unchanged(folder, &before);
        }
    }
    assert!(kept.there.len() + 60 < there, "{}", kept.there.len());
    unchanged(folder, &before);
    drop(table);
    unchanged(folder, &before);
    let table = open(folder);
    unchanged(folder, &before);
    check(&table, &mut numbers, &kept);

    // Round 4: rows that equal deleted ones are inserted again. Each is
    // there under a new row number, and its deleted twin is not.
    let mut pairs = Vec::new();
    for _ in 0..10 {
        pairs.extend(insert_deleted_again(&table, &mut numbers, &mut kept));
    }
    assert!(pairs.len() >= 10);
    let again = |table: &Table, kept: &Kept| {
        for &(new, old) in &pairs {
            assert!(new > old);
            let values = &kept.there.iter().find(|row| row.0 == new).expect("there").1;
            for shape in &SHAPES {
                let value = values[shape.indexed_at].clone();
                let query = Query::new(shape.indexed)
                    .low(End::Included(value.clone()))
                    .high(End::Included(value));
                let rows = table.select(&query).expect("select");
                let row = rows.iter().find(|row| row.number == new).expect("the row");
                let own: Vec<Value> = shape.columns.iter().map(|&at| values[at].clone()).collect();
                assert_eq!(row.values, own);
                assert!(rows.iter().all(|row| row.number != old));
            }
        }
    };
    again(&table, &kept);
    check(&table, &mut numbers, &kept);
    drop(table);
    let table = open(folder);
    again(&table, &kept);
    check(&table, &mut numbers, &kept);
    // One more is inserted after the open, and is a new row too.
    let last = kept.last;
    let more = insert_deleted_again(&table, &mut numbers, &mut kept);
    assert!(more.iter().all(|&(new, old)| new > last && old <= last));
    table.close().expect("close");
    let table = open(folder);
    again(&table, &kept);
    check(&table, &mut numbers, &kept);

    // Round 5: every row is deleted, and the table goes on.
    let before = column_files(folder);
    let all: BTreeSet<u64> = kept.there.iter().map(|row| row.0).collect();
    assert!(all.len() > 100, "{}", all.len());
    let deleted = table.delete(&Query::new("vendor")).expect("delete");
    assert_eq!(deleted, kept.delete(&all));
    check(&table, &mut numbers, &kept);
    unchanged(folder, &before);
    drop(table);
    let table = open(folder);
    check(&table, &mut numbers, &kept);
    assert_eq!(table.counts().deleted_rows, kept.last);
    steps(&table, &mut numbers, &mut kept, 40);
    assert!(!kept.there.is_empty());
    drop(table);
    let table = open(folder);
    check(&table, &mut numbers, &kept);
    table.close().expect("close");
    let table = open(folder);
    check(&table, &mut numbers, &kept);
}
