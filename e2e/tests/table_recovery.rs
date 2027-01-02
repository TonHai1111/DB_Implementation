//! End to end: a table that is dropped without a close has its rows.
//!
//! A table of three projections, one indexed on an `int`, one on a
//! `float` and one on a `text` column, goes through several rounds. In
//! each, rows from a fixed seed, with missing values, are inserted, some
//! one at a time and some as a list, the table is dropped without a
//! close, as after a crash of its program, and opened, and every
//! projection is checked against a list the test keeps of its own,
//! through `rows_of` and through `select` with and without a range.
//!
//! The buckets are small, so rows are in column files. The rounds:
//!
//! 1. A new table: every row is in the log, and the column files are in
//!    no list.
//! 2. After a clean close, which wrote the table's list: rows are in the
//!    column files of the list, and the rows after it in the log.
//! 3. With a small `max_log_bytes`: the table makes save points by
//!    itself, and the log stays small.
//! 4. The log is cut in the middle of its last record before the open:
//!    every row but the last is there, in every projection, and the last
//!    is in none.
//! 5. With `sync_writes`.
//!
//! The test drops the table and does not kill a program: a test that
//! does that comes later.

use std::cmp::Ordering;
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

const BUCKET_ROWS: usize = 32;
const MAX_OPEN_BUCKETS: usize = 6;
/// The ranges that are asked of each projection at every check.
const RANGES: usize = 20;
/// The size of the log past which the table of the third round makes a
/// save point.
const SMALL_LOG: u64 = 6000;

/// The settings of a round: small buckets, and the two settings of the
/// log.
fn options(max_log_bytes: u64, sync_writes: bool) -> Options {
    Options {
        bucket_rows: BUCKET_ROWS,
        max_open_buckets: MAX_OPEN_BUCKETS,
        max_log_bytes,
        sync_writes,
    }
}

/// The size of the log of the rounds that make no save point by
/// themselves: the default.
fn large_log() -> u64 {
    Options::default().max_log_bytes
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

/// What `select` must give, from the list of the inserted rows: the rows
/// whose indexed value is in the range, sorted by the indexed value and
/// then by the row number, with the columns of the projection.
fn expected(inserted: &[(u64, Vec<Value>)], shape: &Shape, low: &End, high: &End) -> Vec<Row> {
    let mut rows: Vec<&(u64, Vec<Value>)> = inserted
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

/// Inserts `count` rows from the seed, some one at a time and some as a
/// list, and adds them to the list of the test. Every row gets the row
/// number after that of the row before it.
fn insert(
    table: &Table,
    numbers: &mut Numbers,
    inserted: &mut Vec<(u64, Vec<Value>)>,
    count: usize,
) {
    let end = inserted.len() + count;
    while inserted.len() < end {
        let left = (end - inserted.len()) as u64;
        let rows: Vec<Vec<Value>> = (0..(numbers.below(20) + 1).min(left))
            .map(|_| random_row(numbers))
            .collect();
        let given = if rows.len() == 1 {
            vec![table.insert(&rows[0]).expect("insert")]
        } else {
            table.insert_rows(&rows).expect("insert rows")
        };
        for (number, values) in given.into_iter().zip(rows) {
            assert_eq!(number, inserted.len() as u64 + 1);
            inserted.push((number, values));
        }
    }
}

/// Checks every projection of the table against the list of the test:
/// through `select` with no range, and with ranges from the seed.
fn check(table: &Table, numbers: &mut Numbers, inserted: &[(u64, Vec<Value>)]) {
    for shape in &SHAPES {
        let whole = table.select(&Query::new(shape.indexed)).expect("select");
        let all = expected(inserted, shape, &End::Open, &End::Open);
        assert_eq!(whole.len(), inserted.len(), "{}", shape.indexed);
        assert_eq!(whole, all, "{}", shape.indexed);
        let name = format!("by_{}", shape.indexed);
        assert_eq!(table.rows_of(&name).expect("rows"), all, "{name}");

        let mut with_rows = 0;
        for _ in 0..RANGES {
            let mut value = || {
                let row = &inserted[numbers.below(inserted.len() as u64) as usize];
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
            assert_eq!(rows, expected(inserted, shape, &low, &high), "{query:?}");
            with_rows += usize::from(!rows.is_empty());
        }
        assert!(with_rows > RANGES / 2, "{}: {with_rows}", shape.indexed);
    }
}

/// The names of the column files in `folder`, sorted. It reads no file,
/// and so it works on a folder a table holds open too.
fn column_files(folder: &Path) -> Vec<String> {
    let mut names: Vec<String> = fs::read_dir(folder)
        .expect("read the folder")
        .map(|entry| entry.expect("an entry").file_name())
        .map(|name| name.into_string().expect("a name"))
        .filter(|name| name.starts_with("columns-"))
        .collect();
    names.sort();
    names
}

/// The length of the log of the table in `folder`.
fn log_len(folder: &Path) -> u64 {
    fs::metadata(folder.join("log")).expect("the log").len()
}

#[test]
fn a_table_dropped_without_a_close_is_opened_with_every_row_in_every_projection() {
    let folder = tempfile::tempdir().expect("a temporary folder");
    let folder = folder.path();
    let mut numbers = Numbers(149);
    let mut inserted: Vec<(u64, Vec<Value>)> = Vec::new();

    // Round 1: a new table. Every row is in the log, and the column
    // files that were written are in no list.
    let table =
        Table::create_with(folder, description(), options(large_log(), false)).expect("create");
    insert(&table, &mut numbers, &mut inserted, 500);
    check(&table, &mut numbers, &inserted);
    let written = column_files(folder);
    assert!(written.len() > 30, "{}", written.len());
    assert!(!folder.join("table-list").exists());
    drop(table);

    let table = Table::open_with(folder, options(large_log(), false)).expect("open");
    assert_eq!(table.counts().rows_from_log, 500);
    assert_eq!(table.counts().column_files, written.len() as u64);
    check(&table, &mut numbers, &inserted);

    // Round 2: more rows and a clean close, which writes the list and
    // empties the log. Then rows that are in the log only, and in column
    // files the list does not name.
    insert(&table, &mut numbers, &mut inserted, 300);
    table.close().expect("close");
    assert!(folder.join("table-list").exists());
    let list = fs::read(folder.join("table-list")).expect("read the list");
    let empty_log = log_len(folder);
    let in_the_list = column_files(folder);

    let table = Table::open_with(folder, options(large_log(), false)).expect("open");
    assert_eq!(table.counts().rows_from_log, 0);
    insert(&table, &mut numbers, &mut inserted, 350);
    assert!(column_files(folder).len() > in_the_list.len());
    assert!(log_len(folder) > empty_log);
    drop(table);
    // The drop made no save point.
    assert_eq!(fs::read(folder.join("table-list")).expect("read"), list);

    let table = Table::open_with(folder, options(large_log(), false)).expect("open");
    assert_eq!(table.counts().rows_from_log, 350);
    check(&table, &mut numbers, &inserted);
    drop(table);

    // Round 3: a small log. The table makes save points by itself: the
    // list changes, the log stays small, and only the rows since the
    // last save point come from the log.
    let table = Table::open_with(folder, options(SMALL_LOG, false)).expect("open");
    assert_eq!(table.counts().rows_from_log, 350);
    let mut largest_log = 0;
    for _ in 0..40 {
        insert(&table, &mut numbers, &mut inserted, 20);
        largest_log = largest_log.max(log_len(folder));
    }
    assert!(largest_log <= SMALL_LOG, "{largest_log}");
    assert_ne!(fs::read(folder.join("table-list")).expect("read"), list);
    let list = fs::read(folder.join("table-list")).expect("read the list");
    drop(table);
    assert_eq!(fs::read(folder.join("table-list")).expect("read"), list);

    let table = Table::open_with(folder, options(SMALL_LOG, false)).expect("open");
    let from_log = table.counts().rows_from_log;
    assert!(from_log < 200, "{from_log}");
    assert_eq!(inserted.len(), 1950);
    check(&table, &mut numbers, &inserted);

    // Round 4: the log is cut in the middle of its last record. The rows
    // before it are in the column files of the list, in column files of
    // no list and in the log.
    insert(&table, &mut numbers, &mut inserted, 180);
    drop(table);
    let table = Table::open_with(folder, options(large_log(), false)).expect("open");
    insert(&table, &mut numbers, &mut inserted, 120);
    let before_the_last = log_len(folder);
    let last = random_row(&mut numbers);
    let last_number = table.insert(&last).expect("insert");
    assert_eq!(last_number, inserted.len() as u64 + 1);
    let with_the_last = log_len(folder);
    assert!(with_the_last > before_the_last + 16);
    // The row was in the table, in every projection.
    let mut with_it = inserted.clone();
    with_it.push((last_number, last.clone()));
    check(&table, &mut numbers, &with_it);
    drop(table);
    let log = fs::OpenOptions::new()
        .write(true)
        .open(folder.join("log"))
        .expect("open the log");
    log.set_len(before_the_last + (with_the_last - before_the_last) / 2)
        .expect("cut the log");
    drop(log);

    let table = Table::open_with(folder, options(large_log(), false)).expect("open");
    // Every row but the last is there, in every projection, and the last
    // is in none: `check` compares every projection whole.
    check(&table, &mut numbers, &inserted);
    for shape in &SHAPES {
        let rows = table.select(&Query::new(shape.indexed)).expect("select");
        assert!(rows.iter().all(|row| row.number != last_number));
        assert_eq!(rows.len(), inserted.len());
    }
    // The half of a record is gone from the log, and the next row gets
    // the number of the lost one.
    assert_eq!(log_len(folder), before_the_last);
    let again = random_row(&mut numbers);
    assert_eq!(table.insert(&again).expect("insert"), last_number);
    inserted.push((last_number, again));
    drop(table);

    // Round 5: with `sync_writes`, the same rows come back.
    let table = Table::open_with(folder, options(large_log(), true)).expect("open");
    check(&table, &mut numbers, &inserted);
    insert(&table, &mut numbers, &mut inserted, 150);
    drop(table);
    let table = Table::open_with(folder, options(large_log(), true)).expect("open");
    assert!(table.counts().rows_from_log >= 150);
    check(&table, &mut numbers, &inserted);
    insert(&table, &mut numbers, &mut inserted, 50);
    table.close().expect("close");

    // After a clean close nothing comes from the log, and every row is
    // there.
    assert_eq!(log_len(folder), empty_log);
    let table = Table::open_with(folder, options(large_log(), false)).expect("open");
    assert_eq!(table.counts().rows_from_log, 0);
    assert_eq!(inserted.len(), 2451);
    check(&table, &mut numbers, &inserted);
}
